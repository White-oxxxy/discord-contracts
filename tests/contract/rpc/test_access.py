from asyncio import Event
from collections.abc import AsyncIterator
from types import ModuleType
from unittest.mock import AsyncMock, Mock

import grpc
import pytest
from google.protobuf.descriptor import FileDescriptor
from google.protobuf.timestamp_pb2 import Timestamp
from grpc import aio


@pytest.fixture
def servicer(access_service: ModuleType) -> Mock:
    return Mock(spec=access_service.AccessServiceServicer, CheckGuildAccess=AsyncMock())


@pytest.fixture
async def channel(
    access_service: ModuleType, servicer: Mock
) -> AsyncIterator[aio.Channel]:
    server = aio.server()
    access_service.add_AccessServiceServicer_to_server(servicer, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    try:
        async with aio.insecure_channel(f"127.0.0.1:{port}") as client:
            yield client
    finally:
        await server.stop(0)


def test_check_guild_access_v1(access_messages: ModuleType) -> None:
    schema: FileDescriptor = access_messages.DESCRIPTOR
    service = schema.services_by_name["AccessService"]
    assert service.full_name == "discord_rpc.access.v1.AccessService"
    method = service.methods_by_name["CheckGuildAccess"]
    assert not method.client_streaming
    assert not method.server_streaming
    assert method.input_type.name == "CheckGuildAccessRequest"
    assert method.output_type.name == "CheckGuildAccessResponse"
    assert method.input_type.fields_by_name["requester_id"].number == 1
    assert method.input_type.fields_by_name["guild_id"].number == 2
    assert method.output_type.fields_by_name["allowed"].number == 1
    assert method.output_type.fields_by_name["reason"].number == 2
    assert method.output_type.fields_by_name["checked_at"].number == 3


def test_empty_response_has_no_decision(access_messages: ModuleType) -> None:
    response = access_messages.CheckGuildAccessResponse()
    assert not response.HasField("allowed")
    assert response.reason == access_messages.GUILD_ACCESS_REASON_UNSPECIFIED
    assert not response.HasField("checked_at")


@pytest.mark.parametrize(
    ("allowed", "reason", "number"),
    [
        (True, "GUILD_ACCESS_REASON_OWNER", 1),
        (True, "GUILD_ACCESS_REASON_ADMINISTRATOR", 2),
        (False, "GUILD_ACCESS_REASON_DENIED", 3),
    ],
)
async def test_check_guild_access(
    access_messages: ModuleType,
    access_service: ModuleType,
    channel: aio.Channel,
    servicer: Mock,
    allowed: bool,
    reason: str,
    number: int,
) -> None:
    request = access_messages.CheckGuildAccessRequest(
        requester_id="18446744073709551614", guild_id="123456789012345678"
    )
    checked_at = Timestamp(seconds=1_789_000_000, nanos=123_456_000)
    servicer.CheckGuildAccess.return_value = access_messages.CheckGuildAccessResponse(
        allowed=allowed,
        reason=access_messages.GuildAccessReason.Value(reason),
        checked_at=checked_at,
    )
    stub = access_service.AccessServiceStub(channel)
    response = await stub.CheckGuildAccess(request, timeout=2)
    assert servicer.CheckGuildAccess.call_args.args[0] == request
    assert response.HasField("allowed")
    assert response.allowed is allowed
    assert response.reason == number
    assert response.checked_at == checked_at


@pytest.mark.parametrize(
    "status", [grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED]
)
async def test_rpc_failure_is_not_denial(
    access_messages: ModuleType,
    access_service: ModuleType,
    channel: aio.Channel,
    servicer: Mock,
    status: grpc.StatusCode,
) -> None:
    async def unavailable(
        request: object, context: aio.ServicerContext[object, object]
    ) -> None:
        if status == grpc.StatusCode.DEADLINE_EXCEEDED:
            await Event().wait()
        await context.abort(grpc.StatusCode.UNAVAILABLE)

    servicer.CheckGuildAccess.side_effect = unavailable
    request = access_messages.CheckGuildAccessRequest(
        requester_id="123", guild_id="456"
    )
    stub = access_service.AccessServiceStub(channel)
    timeout = 0.1 if status == grpc.StatusCode.DEADLINE_EXCEEDED else 2
    with pytest.raises(aio.AioRpcError) as error:
        await stub.CheckGuildAccess(request, timeout=timeout)
    assert error.value.code() == status
