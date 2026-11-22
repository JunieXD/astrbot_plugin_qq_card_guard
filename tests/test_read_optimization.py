from dataclasses import replace

import pytest
from conftest import ADMIN, A, G, U
from test_platform import Bot, adapter

from qq_card_guard.config import GuardError, Later, parse_settings
from qq_card_guard.store import key


async def test_local_probes_still_work_when_qq_budget_is_exhausted(env):
    env.box.settings = replace(env.box.settings, pace=replace(env.box.settings.pace, reads_per_hour=60))
    for _ in range(39):
        await env.store.call("reserve_read", A, env.clock(), 60, 0)
    bot = Bot()
    api = adapter(env, bot)
    assert await api.identity() == A
    bot.result = {"online": True, "good": True}
    assert await api.online()
    budget = await env.store.call("read_status", A, env.clock(), 60)
    assert budget["used"] == 39
    assert budget["local_used"] == 2
    with pytest.raises(Later) as error:
        await api.member(G, ADMIN)
    assert error.value.code == "read_budget"
    assert error.value.details["threshold"] == 39
    assert [c["action"] for c in bot.calls] == ["get_login_info", "get_status"]


async def test_local_statistics_expire_and_do_not_mix_accounts(env):
    await env.store.call("record_local_read", A, env.clock())
    await env.store.call("record_local_read", ADMIN, env.clock())
    await env.store.call("reserve_read", A, env.clock(), 1800, 0)
    budget = await env.store.call("read_status", A, env.clock(), 1800)
    assert (budget["used"], budget["local_used"], budget["ordinary"]) == (1, 1, 1170)
    env.clock.now += 3601
    await env.store.call("maintain", env.clock())
    budget = await env.store.call("read_status", A, env.clock(), 1800)
    assert (budget["used"], budget["local_used"]) == (0, 0)


def test_requested_budget_is_supported_and_bounded():
    assert parse_settings({"pace": {"reads_per_hour": 1800}}).pace.reads_per_hour == 1800
    with pytest.raises(GuardError):
        parse_settings({"pace": {"reads_per_hour": 3601}})


async def test_cleanup_reuses_only_bot_permission_within_the_current_job(env):
    token = env.service.inspections.set({})
    try:
        assert await env.service.manager(env.adapter, G, A, reuse=True)
        before = len(env.adapter.reads)
        assert await env.service.manager(env.adapter, G, A, reuse=True)
        assert len(env.adapter.reads) == before
        # A new punishment and an administrator command cannot use this reuse.
        assert await env.service.manager(env.adapter, G, A)
        assert await env.service.manager(env.adapter, G, ADMIN, reuse=True)
        assert await env.service.manager(env.adapter, G, ADMIN, reuse=True)
        assert len(env.adapter.reads) == before + 3
    finally:
        env.service.inspections.reset(token)
    before = len(env.adapter.reads)
    assert await env.service.manager(env.adapter, G, A, reuse=True)
    assert len(env.adapter.reads) == before + 1


@pytest.mark.parametrize("change", ["expired", "clock_back", "connection", "role", "group", "departed"])
async def test_permission_reuse_is_invalidated_before_cleanup(env, change):
    token = env.service.inspections.set({})
    try:
        assert await env.service.manager(env.adapter, G, A, reuse=True)
        before = len(env.adapter.reads)
        if change == "expired":
            env.clock.now += 10
        elif change == "clock_back":
            env.clock.now -= 1
        elif change == "connection":
            env.adapter.binding = "reconnected"
        elif change == "role":
            env.adapter.people[A] = replace(env.adapter.people[A], role="member")
            await env.notice("group_admin", uid=A, sub_type="unset")
        elif change == "group":
            env.service.invalidate(A, G, "0")
        else:
            await env.notice("group_decrease", uid=A, sub_type="kick")
            env.adapter.people.pop(A)
        if change == "departed":
            with pytest.raises(GuardError):
                await env.service.manager(env.adapter, G, A, reuse=True)
        else:
            assert await env.service.manager(env.adapter, G, A, reuse=True) is (change != "role")
        assert len(env.adapter.reads) > before
    finally:
        env.service.inspections.reset(token)


async def test_permission_change_during_read_is_not_cached(env):
    token = env.service.inspections.set({})
    try:

        async def demote(uid):
            if uid == A:
                env.service.invalidate(A, G, A)

        env.adapter.read_hook = demote
        assert not await env.service.manager(env.adapter, G, A, reuse=True)
        env.adapter.read_hook = None
        before = len(env.adapter.reads)
        assert await env.service.manager(env.adapter, G, A, reuse=True)
        assert len(env.adapter.reads) == before + 1
    finally:
        env.service.inspections.reset(token)


@pytest.mark.parametrize("uid", [U, ADMIN])
async def test_a_fitting_card_on_the_message_skips_the_read(env, uid):
    # Whether the speaker is exempt (the owner) or not, a fitting card leaves nothing to do.
    env.adapter.people[uid] = replace(env.adapter.people[uid], card="大三-某某大学")
    for _ in range(3):
        env.clock.now += 3600
        assert await env.speak(uid) is None
    assert not env.adapter.reads
    stats = await env.store.call("get", "stats:" + key(A, G))
    assert stats["counts"]["message_card"] == 3


async def test_an_unfitting_card_on_the_message_is_still_read(env):
    assert (await env.speak())["phase"] == "notify"
    assert len(env.adapter.reads) == 1


async def test_an_earlier_card_does_not_vouch_for_a_message_without_one(env):
    env.adapter.people[U] = replace(env.adapter.people[U], card="大三-某某大学")
    await env.speak()
    env.adapter.message_cards = False
    env.clock.now += 10
    await env.speak()
    assert len(env.adapter.reads) == 1


async def test_a_fitting_card_still_settles_a_round_left_archived_by_a_reload(env):
    first = await env.step(await env.speak())
    assert first["phase"] == "watch" and first["recall_state"] == "pending"
    env.clock.now = first["next_round"] + 1
    second = await env.speak()
    assert second["phase"] == "notify"
    # A reload closes the unsent second round, leaving only the archived first reminder.
    await env.store.call("close_db")
    await env.store.call("open_db")
    assert (await env.store.call("case", second["id"]))["phase"] == "closed"
    env.adapter.people[U] = replace(env.adapter.people[U], card="大三-某某大学")
    await env.speak()
    case = await env.store.call("case", first["id"])
    assert case["phase"] == "settle"
    assert (await env.step(case))["recall_state"] == "recalled"


async def test_a_card_timing_out_the_rule_is_left_to_the_exemption_checks(env):
    env.box.settings = replace(env.box.settings, groups=(replace(env.policy, pattern=r"(?:a|a|a|a|a|a)+$"),))
    env.adapter.people[ADMIN] = replace(env.adapter.people[ADMIN], card="a" * 14 + "!")
    # The owner is exempt before any card is matched, so the slow rule cannot pause the group.
    assert await env.speak(ADMIN) is None
    assert len(env.adapter.reads) == 1
