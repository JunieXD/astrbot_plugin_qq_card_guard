import asyncio
from dataclasses import replace
from types import SimpleNamespace

import pytest
from aiocqhttp.exceptions import ActionFailed
from conftest import A, G, U

from qq_card_guard.config import ApiFailure, GuardError, Later
from qq_card_guard.platform import Adapter, Router
from qq_card_guard.rules import message_fingerprint


class Bot:
    def __init__(self):
        self._wsr_api_clients = {A: object()}
        self.calls = []
        self.result = {"user_id": A}
        self.failure = None

    async def call_action(self, **kwargs):
        self.calls.append(kwargs)
        if self.failure:
            raise self.failure
        return self.result


def adapter(env, bot):
    return Adapter(
        "platform",
        bot,
        env.store,
        lambda: env.box.settings.pace,
        env.journal,
        clock=env.clock,
        sleep=env.clock.sleep,
    )


async def test_explicit_self_id_and_segment_messages(env):
    bot = Bot()
    api = adapter(env, bot)
    assert await api.identity() == A
    bot.result = {"message_id": 1234}
    message = [{"type": "text", "data": {"text": "[CQ:at,qq=all] is literal text"}}]
    assert await api.notify(G, message, lambda: None) == "1234"
    assert bot.calls[-1]["self_id"] == A
    assert bot.calls[-1]["message"] == message


async def test_transport_task_calls_final_fence_after_queued_notice(env):
    bot = Bot()
    api = adapter(env, bot)
    await api.identity()
    changed = False

    def notice():
        nonlocal changed
        changed = True

    def fence():
        if changed:
            raise Later("资料变更", env.clock() + 5)

    asyncio.get_running_loop().call_soon(notice)
    with pytest.raises(Later):
        await api.ban(G, U, 60, fence)
    assert len(bot.calls) == 1


async def test_connection_generation_changes_and_blocks_wrong_account(env):
    bot = Bot()
    api = adapter(env, bot)
    await api.identity()
    original = api.stamp()
    bot._wsr_api_clients[A] = object()
    assert api.stamp() != original
    assert api.recovery_until > env.clock()
    bot._wsr_api_clients = {"999999": object()}
    with pytest.raises(GuardError, match="账号改变"):
        api.stamp()


async def test_missing_or_multiple_connections_fail_closed(env):
    bot = Bot()
    api = adapter(env, bot)
    bot._wsr_api_clients = {}
    with pytest.raises(Later, match="未连接"):
        await api.identity()
    bot._wsr_api_clients = {A: object(), "999999": object()}
    with pytest.raises(GuardError, match="多个"):
        await api.identity()


async def test_api_error_cools_connection_and_preserves_redacted_cause(env):
    bot = Bot()
    api = adapter(env, bot)
    bot.failure = RuntimeError("10054 token=private-token")
    with pytest.raises(GuardError) as error:
        await api.identity()
    assert error.value.__cause__ is bot.failure
    assert "private-token" not in str(error.value)
    assert await env.store.call("get", "connection:platform", 0) > env.clock()


@pytest.mark.parametrize("wrong", ["group", "sender", "time", "contents", "id"])
async def test_recall_rejects_reused_id_or_wrong_message(env, wrong):
    bot = Bot()
    api = adapter(env, bot)
    await api.identity()
    message = [{"type": "at", "data": {"qq": U}}, {"type": "text", "data": {"text": "改名"}}]
    case = dict(gid=G, message_id="123", sent_at=env.clock(), message_hash=message_fingerprint(message))
    bot.result = dict(
        group_id=G, sender={"user_id": A}, message_id=123, time=int(env.clock()), message=message
    )
    field = {
        "group": "group_id",
        "sender": "sender",
        "time": "time",
        "contents": "message",
        "id": "message_id",
    }[wrong]
    bot.result[field] = {"sender": {"user_id": U}, "contents": [], "time": 1}.get(wrong, "999999")
    with pytest.raises(GuardError, match="身份或内容"):
        await api.locate_message(case)
    assert all(c["action"] != "delete_msg" for c in bot.calls)


async def test_router_refuses_duplicate_qq_connections(env):
    bots = [Bot(), Bot()]
    platforms = [
        SimpleNamespace(bot=b, meta=lambda i=i: SimpleNamespace(id=str(i), name="aiocqhttp"))
        for i, b in enumerate(bots)
    ]
    context = SimpleNamespace(platform_manager=SimpleNamespace(get_insts=lambda: platforms))
    router = Router(context, env.store, lambda: env.box.settings.pace, env.journal)
    with pytest.raises(GuardError, match="同一QQ"):
        await router.resolve(env.policy)


async def test_group_all_mute_unknown_is_not_assumed_false(env):
    bot = Bot()
    api = adapter(env, bot)
    await api.identity()
    bot.result = {"group_id": G}
    with pytest.raises(GuardError, match="全员禁言状态未知"):
        await api.all_muted(G)
    bot.result["group_all_shut"] = 0
    assert await api.all_muted(G) is False


async def test_member_identity_is_verified(env):
    bot = Bot()
    api = adapter(env, bot)
    await api.identity()
    bot.result = {"user_id": U, "group_id": "999999"}
    with pytest.raises(GuardError, match="身份不一致"):
        await api.member(G, U)


async def test_unrelated_offline_account_does_not_block_bound_account(env):
    selected, offline = Bot(), Bot()
    offline._wsr_api_clients = {}
    platforms = [
        SimpleNamespace(bot=b, meta=lambda i=i: SimpleNamespace(id=str(i), name="aiocqhttp"))
        for i, b in enumerate((selected, offline))
    ]
    context = SimpleNamespace(platform_manager=SimpleNamespace(get_insts=lambda: platforms))
    router = Router(context, env.store, lambda: env.box.settings.pace, env.journal)
    found = await router.resolve(replace(env.policy, bot_qq=A), expected=("0", A))
    assert found.account == A and found.pid == "0"
    assert not offline.calls


async def test_signed_onebot_message_id_is_retained(env):
    bot = Bot()
    api = adapter(env, bot)
    await api.identity()
    bot.result = {"message_id": -12345}
    assert await api.notify(G, [], lambda: None) == "-12345"


async def test_bad_sender_data_is_a_controlled_recall_failure(env):
    bot = Bot()
    api = adapter(env, bot)
    await api.identity()
    bot.result = {"sender": None}
    with pytest.raises(GuardError, match="发送者资料"):
        await api.locate_message({"message_id": "123"})


# What NapCat answered for every member read once the account had been kicked.
FAILED_READ = {
    "status": "failed",
    "retcode": 1200,
    "message": "Timeout: NTEvent serviceAndMethod:NodeIKernelProfileService/fetchUserDetailInfo",
}


async def test_repeated_read_timeouts_pause_reads_until_one_probe_succeeds(env):
    bot = Bot()
    api = adapter(env, bot)
    bot.result = FAILED_READ
    for uid in (U, "200002", "200003"):
        with pytest.raises(ApiFailure):
            await api.call("get_group_member_info", group_id=G, user_id=uid)
    paused = api.reads_paused_until
    assert paused == env.clock() + 300
    assert env.journal.records[-1]["kind"] == "QQ读取暂停"

    # Other members wait behind the shared pause without asking QQ or using the read budget.
    def used():
        return env.store.call("read_status", A, env.clock(), 600)

    calls, reads = len(bot.calls), (await used())["used"]
    assert reads == 3
    with pytest.raises(Later) as caught:
        await api.call("get_group_member_info", group_id=G, user_id="200004")
    assert caught.value.code == "read_backoff" and caught.value.until == paused
    assert len(bot.calls) == calls
    assert (await used())["used"] == reads
    # NapCat answers status locally, so the offline check keeps working.
    bot.result = {"online": False}
    assert not await api.online()

    # One probe after each pause; while it fails the pause grows to twenty minutes and stays there.
    bot.result = FAILED_READ
    for pause in (600, 1200, 1200):
        env.clock.now = api.reads_paused_until
        with pytest.raises(ApiFailure):
            await api.call("get_group_member_info", group_id=G, user_id=U)
        assert api.reads_paused_until == env.clock() + pause

    env.clock.now = api.reads_paused_until
    bot.result = {"user_id": U}
    assert await api.call("get_group_member_info", group_id=G, user_id=U) == {"user_id": U}
    assert api.read_failures == 0
    bot.result = FAILED_READ
    with pytest.raises(ApiFailure):
        await api.call("get_group_member_info", group_id=G, user_id=U)
    assert api.reads_paused_until < env.clock()


async def test_transport_failures_also_pause_reads(env):
    bot = Bot()
    api = adapter(env, bot)
    bot.failure = RuntimeError("websocket closed")
    for _ in range(3):
        with pytest.raises(GuardError, match="未正常完成"):
            await api.call("get_group_member_info", group_id=G, user_id=U)
    assert api.reads_paused_until > env.clock()


@pytest.mark.parametrize(
    "action, params, message",
    [
        ("get_msg", dict(message_id="123"), "消息不存在"),
        ("get_group_member_info", dict(group_id=G, user_id=U), f"群({G})成员{U}不存在"),
        ("get_group_member_info", dict(group_id=G, user_id=U), f"Uin2Uid Error: 用户ID {U} 不存在"),
    ],
)
async def test_definite_answers_do_not_pause_reads(env, action, params, message):
    bot = Bot()
    api = adapter(env, bot)
    bot.failure = ActionFailed(dict(status="failed", retcode=1200, message=message, wording=message))
    for _ in range(3):
        with pytest.raises(ApiFailure):
            await api.call(action, **params)
    assert api.read_failures == 0 and api.reads_paused_until == 0


async def test_definite_answers_between_timeouts_do_not_reset_the_count(env):
    bot = Bot()
    api = adapter(env, bot)
    missing = f"群({G})成员{U}不存在"
    timeout = ActionFailed(FAILED_READ)
    gone = ActionFailed(dict(FAILED_READ, message=missing, wording=missing))
    for failure in (timeout, gone, timeout, gone):
        bot.failure = failure
        with pytest.raises(ApiFailure):
            await api.call("get_group_member_info", group_id=G, user_id=U)
    assert api.read_failures == 2 and api.reads_paused_until == 0
    bot.failure = timeout
    with pytest.raises(ApiFailure):
        await api.call("get_group_member_info", group_id=G, user_id=U)
    assert api.reads_paused_until == env.clock() + 300
