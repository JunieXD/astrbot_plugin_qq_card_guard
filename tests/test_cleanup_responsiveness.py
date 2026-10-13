"""Bounded cleanup reuse and subsecond scheduling, without live moderation."""

import asyncio
from dataclasses import replace

import pytest
from conftest import ADMIN, A, G, U
from test_caching_scheduling import queue
from test_early_preparation import pending_ban
from test_platform import Bot, adapter
from test_responsive_actions import LifecycleBot

from qq_card_guard.config import Later, Stage
from qq_card_guard.executor import Executor
from qq_card_guard.scheduling import COALESCE_SECONDS
from qq_card_guard.store import key
from qq_card_guard.timing import ActionTiming


@pytest.fixture(autouse=True)
def deterministic_delays(monkeypatch):
    monkeypatch.setattr("qq_card_guard.executor.random.uniform", lambda low, high: (low + high) / 2)


async def reminders(env, count=2, *, muted=False):
    env.box.settings = replace(
        env.box.settings,
        groups=(replace(env.policy, mode="提醒并禁言" if muted else "只提醒", stages=(Stage(1),)),),
        pace=replace(
            env.box.settings.pace,
            notify_min=0,
            notify_max=1,
            ban_min=1,
            ban_max=2,
            unmute_min=0,
            unmute_max=1,
            recall_min=1,
            recall_max=2,
        ),
    )
    cases = []
    for _ in range(count):
        case = await env.step(await env.speak())
        if muted:
            case = await env.step(case)
        cases.append(case)
        if len(cases) < count:
            env.clock.now = case["next_round"] + 1
            env.adapter.people[U] = replace(env.adapter.people[U], muted_until=0)
    env.adapter.people[U] = replace(env.adapter.people[U], card="大三-某某大学")
    await env.service.settle_member(A, G, U, "符合规则", source="group_card")
    return [await env.store.call("case", c["id"]) for c in cases]


async def test_latest_reminder_first_with_separate_message_checks_and_paced_writes(env):
    old, current = await reminders(env)
    before = len(env.adapter.reads)
    await env.service.tick()
    await asyncio.gather(*tuple(env.service.jobs))
    recalls = [w for w in env.adapter.writes if w[0] == "recall"]
    assert [w[1] for w in recalls] == [current["message_id"], old["message_id"]]
    assert recalls[1][2] - recalls[0][2] >= 1.5
    assert len(env.adapter.reads) - before == 3  # permission plus stable target double read
    assert len([r for r in env.journal.records if r["kind"] == "收尾核验复用"]) == 1
    assert not env.service.running and not env.service.failure


async def test_unmute_comes_before_latest_recall_and_does_not_reuse_unmute_facts(env):
    old, current = await reminders(env, muted=True)
    before = len(env.adapter.reads)
    await env.service.tick()
    await asyncio.gather(*tuple(env.service.jobs))
    assert [w[0] for w in env.adapter.writes][-3:] == ["unmute", "recall", "recall"]
    assert [w[1] for w in env.adapter.writes if w[0] == "recall"] == [
        current["message_id"],
        old["message_id"],
    ]
    # The target is read twice again after unmute; only the bot's permission is reused.
    assert len(env.adapter.reads) - before == 5
    assert sum(uid == U for _, uid, _ in env.adapter.reads[before:]) == 4
    traces = [r for r in env.journal.records if r["kind"] == "操作耗时" and r["phase"] == "settle"]
    assert [r.get("cleanup_reused", False) for r in traces] == [False, False, True]
    assert all(r["trigger_source"] == "group_card" for r in traces)


@pytest.mark.parametrize("change", ["card", "permission", "ban", "connection", "policy", "expiry", "speech"])
async def test_changed_facts_invalidate_cleanup_reuse(env, change):
    old, current = await reminders(env)

    async def after_write(kind):
        if kind != "recall":
            return
        env.adapter.after_hook = None
        if change == "card":
            env.adapter.people[U] = replace(env.adapter.people[U], card="又改坏了")
            await env.notice("group_card", card_new="又改坏了")
        elif change == "permission":
            env.adapter.people[A] = replace(env.adapter.people[A], role="member")
            await env.notice("group_admin", uid=A, sub_type="unset")
        elif change == "ban":
            env.adapter.people[U] = replace(env.adapter.people[U], muted_until=int(env.clock()) + 600)
            await env.notice("group_ban", sub_type="ban", duration=600, operator_id=ADMIN)
        elif change == "connection":
            env.adapter.binding = "new-session"
        elif change == "policy":
            env.box.settings = replace(env.box.settings, groups=(replace(env.policy, format_help="新说明"),))
        elif change == "expiry":
            await env.clock.sleep(11)
        else:
            await queue(env)

    env.adapter.after_hook = after_write
    before = len(env.adapter.reads)
    await env.service._work("case", current)
    assert len(env.adapter.reads) - before > 3
    assert not [r for r in env.journal.records if r["kind"] == "收尾核验复用"]
    assert [r for r in env.journal.records if r["kind"] == "收尾核验复用失效"]
    if change in ("card", "permission"):
        assert [w[1] for w in env.adapter.writes if w[0] == "recall"] == [current["message_id"]]
        assert (await env.store.call("case", old["id"]))["phase"] in ("watch", "settle")
    assert not any(w[0] == "unmute" for w in env.adapter.writes)


async def test_each_reminder_still_requires_its_own_ownership_check(env):
    old, current = await reminders(env)
    env.adapter.messages[old["message_id"]]["sender"] = {"user_id": ADMIN}
    await env.service._work("case", current)
    assert [w[1] for w in env.adapter.writes if w[0] == "recall"] == [current["message_id"]]
    saved = await env.store.call("case", old["id"])
    assert saved["recall_state"] == "manual" and saved["phase"] == "closed"
    assert not await env.store.call("has_operation", old["id"], "recall")


@pytest.mark.parametrize("change", ["card", "expiry", "cancel", "unknown"])
async def test_reused_cleanup_keeps_final_fence_and_unknown_write_is_never_replayed(env, change):
    old, current = await reminders(env)
    calls = 0

    async def before_write(kind):
        nonlocal calls
        if kind != "recall":
            return
        calls += 1
        if calls != 2:
            return
        if change == "card":
            env.adapter.people[U] = replace(env.adapter.people[U], card="又改坏了")
            await env.notice("group_card", card_new="又改坏了")
        elif change == "expiry":
            await env.clock.sleep(11)
        elif change == "cancel":
            raise asyncio.CancelledError()
        else:
            env.adapter.fail = "recall"

    env.adapter.before_hook = before_write
    if change == "cancel":
        with pytest.raises(asyncio.CancelledError):
            await env.service._work("case", current)
    else:
        await env.service._work("case", current)
    assert calls == 2
    operation = await env.store.call("has_operation", old["id"], "recall")
    if change == "unknown":
        assert operation["status"] == "unknown"
        saved = await env.store.call("case", old["id"])
        assert saved["phase"] == "closed" and saved["recall_state"] == "manual"
        await Executor(env.service).process(saved, env.adapter)
        assert calls == 2
    else:
        assert not operation
        assert len([w for w in env.adapter.writes if w[0] == "recall"]) == 1
    assert not env.service.running and not env.service.account_locks[A].locked()


async def test_cleanup_batch_is_bounded_and_next_job_does_not_reuse_facts(env):
    cases = await reminders(env, 5)
    before = len(env.adapter.reads)
    await env.service._work("case", cases[-1])
    assert len([w for w in env.adapter.writes if w[0] == "recall"]) == 4
    assert (await env.store.call("case", cases[0]["id"]))["phase"] == "settle"
    await env.service._work("case", cases[0])
    assert len([w for w in env.adapter.writes if w[0] == "recall"]) == 5
    assert len(env.adapter.reads) - before == 6


async def test_departed_or_rejoined_member_never_inherits_cached_cleanup_identity(env):
    old, current = await reminders(env)

    async def after_write(kind):
        if kind == "recall":
            env.adapter.after_hook = None
            await env.notice("group_decrease", sub_type="leave", operator_id=U)
            await env.clock.sleep(0.1)
            await env.notice("group_increase")
            env.adapter.people[U] = replace(env.adapter.people[U], joined=int(env.clock()), card="未改名")

    env.adapter.after_hook = after_write
    await env.service._work("case", current)
    assert not [r for r in env.journal.records if r["kind"] == "收尾核验复用"]
    assert (await env.store.call("case", old["id"]))["recall_state"] == "recalled"
    assert not any(w[0] in ("ban", "unmute") for w in env.adapter.writes)


async def test_expiring_manual_exemption_cannot_authorize_cached_recall(env):
    old, current = await reminders(env)
    env.adapter.people[U] = replace(env.adapter.people[U], card="未改名")
    await env.store.call("set_exempt", A, G, U, env.clock() + 2, ADMIN, env.clock())
    await env.service._work("case", current)
    assert [w[1] for w in env.adapter.writes if w[0] == "recall"] == [current["message_id"]]
    assert (await env.store.call("case", old["id"]))["phase"] == "watch"
    assert not [r for r in env.journal.records if r["kind"] == "收尾核验复用"]


async def test_first_speech_coalesces_without_extending_window_or_budget_deferral(env):
    first = await queue(env, 10)
    assert first["eval_at"] == env.clock() + COALESCE_SECONDS
    await env.clock.sleep(0.1)
    second = await queue(env, 11)
    assert second["eval_at"] == first["eval_at"]
    later = env.clock() + 100
    await env.store.call("defer_evaluation", A, G, U, later, "额度", "read_budget")
    assert (await queue(env, 12))["eval_at"] == later


async def test_next_deadline_ignores_running_members_and_reserved_new_work_slots(env):
    first = await queue(env)
    assert await env.store.call("next_due", (), True) == first["eval_at"]
    assert await env.store.call("next_due", (key(A, G, U),), True) is None
    assert await env.store.call("next_due", (), False) is None
    case = await env.speak()
    case = await env.store.call("patch_case", case["id"], {"phase": "watch", "due": env.clock() + 0.25})
    assert await env.store.call("next_due", (), False) == case["due"]


async def test_scheduler_waits_for_subsecond_deadline(env, monkeypatch):
    first = await queue(env)
    timeouts = []

    async def wait_for(awaitable, timeout):
        awaitable.close()
        timeouts.append(timeout)
        env.service.stopped = True
        raise asyncio.TimeoutError()

    monkeypatch.setattr("qq_card_guard.service.asyncio.wait_for", wait_for)
    await env.service.loop()
    assert timeouts == [pytest.approx(first["eval_at"] - env.clock())]
    assert not env.adapter.reads


async def test_clock_crossing_millisecond_wait_deadline_does_not_restart_attempt(env):
    case = await pending_ban(env)
    env.clock.now = case["due"]
    executor = Executor(env.service)
    original = executor.gate
    sleeps = []

    async def sleep(seconds):
        sleeps.append(seconds)
        await env.clock.sleep(seconds - 0.001 if len(sleeps) == 1 else seconds)

    async def gate(*args):
        try:
            return await original(*args)
        except Later as exc:
            if 0 < exc.until - env.clock() < 0.002:
                await env.clock.sleep(0.002)
            raise

    env.service.sleep = sleep
    executor.gate = gate
    await executor.process(case, env.adapter)
    assert len(sleeps) == 2
    assert env.adapter.writes[-1][0] == "ban"
    assert env.adapter.writes[-1][2] >= case["ban_not_before"]


async def test_online_timing_explains_internal_adapter_lock_wait(env):
    case = await env.speak()
    bot, api = Bot(), None
    api = adapter(env, bot)
    entered, release = asyncio.Event(), asyncio.Event()

    async def holder():
        async with api.preparation():
            entered.set()
            await release.wait()

    held = asyncio.create_task(holder())
    await entered.wait()

    async def checked():
        with ActionTiming(env.service, case, "notify").trace() as timing:
            with timing.stage("online"):
                await api.online()

    check = asyncio.create_task(checked())
    await asyncio.sleep(0)
    await env.clock.sleep(0.8)
    release.set()
    await asyncio.gather(held, check)
    trace = [r for r in env.journal.records if r["kind"] == "操作耗时"][-1]
    assert trace["details_ms"]["adapter_lock_wait"] == pytest.approx(800)
    assert trace["stages_ms"]["online"] == pytest.approx(800)
    assert trace["details_ms"]["api:get_status"] == 0
    assert abs(sum(trace["stages_ms"].values()) - trace["duration_ms"]) < 1


@pytest.mark.parametrize("batched", [False, True])
async def test_real_adapter_multi_reminder_cleanup_latency(env, batched):
    old, current = await reminders(env, muted=True)

    class CleanupBot(LifecycleBot):
        async def call_action(self, action, **params):
            if action in ("get_msg", "delete_msg"):
                self.calls.append({"action": action, "at": env.clock(), **params})
                await env.clock.sleep(0.2)
                return env.adapter.messages[params["message_id"]] if action == "get_msg" else {}
            return await super().call_action(action, **params)

    bot = CleanupBot(env)
    api = adapter(env, bot)
    await api.identity()

    async def resolve(*args, **kwargs):
        return api

    env.router.resolve = resolve
    if batched:
        await env.service._work("case", current)
    else:
        # Previous order: current unmute, old reminder, then latest reminder;
        # each recall had its own complete fresh preparation.
        await Executor(env.service).process(current, api)
        await Executor(env.service).process(old, api)
        await Executor(env.service).process(await env.store.call("case", current["id"]), api)
    current = await env.store.call("case", current["id"])
    old = await env.store.call("case", old["id"])
    assert current["recall_state"] == old["recall_state"] == "recalled"
    latency = current["recall_completed_at"] - current["unmute_completed_at"]
    total = max(current["recall_completed_at"], old["recall_completed_at"]) - current["unmute_completed_at"]
    print(f"cleanup batched={batched}: latest_after_unmute={latency:.3f}s, all_after_unmute={total:.3f}s")
    assert latency < 7 if batched else latency > 10
    recalls = [c for c in bot.calls if c["action"] == "delete_msg"]
    lookups = [c for c in bot.calls if c["action"] == "get_msg"]
    assert len(recalls) == len(lookups) == 2
    assert len([c for c in bot.calls if c["action"] == "set_group_ban"]) == 1
    assert recalls[1]["at"] - recalls[0]["at"] >= 1.5
