# /// script
# requires-python = ">=3.11"
# dependencies = ["bumble[android]==0.0.236"]
# ///
"""Peripheral for bluey/examples/gatt-test/checks.rs.

This has the same services as ios-test-peripheral.
"""
import asyncio
import struct
import sys

from bumble import hci
from bumble.att import ATT_Error, ErrorCode
from bumble.core import UUID
from bumble.device import Device
from bumble.gatt import Characteristic, CharacteristicValue, Descriptor, Service
from bumble.l2cap import LeCreditBasedChannelSpec
from bumble.transport import open_transport

READ = Characteristic.Properties.READ
WRITE = Characteristic.Properties.WRITE
READABLE = Characteristic.READABLE
WRITEABLE = Characteristic.WRITEABLE


def test_uuid(n):
    return UUID(f"B1E7{n:04X}-5A3F-4DF6-B802-3D3011084818")


class Counter:
    """Sends an incrementing counter, starting from 0 for each subscription."""

    def __init__(self, device, uuid, properties, interval, indicate):
        self.device = device
        self.interval = interval
        self.indicate = indicate
        self.task = None
        self.characteristic = Characteristic(uuid, properties, Characteristic.Permissions(0))
        self.characteristic.on(Characteristic.EVENT_SUBSCRIPTION, self.on_subscription)

    def on_subscription(self, _connection, notify, indicate):
        if self.task:
            self.task.cancel()
            self.task = None
        if indicate if self.indicate else notify:
            self.task = asyncio.create_task(self.run())

    async def run(self):
        send = self.device.indicate_subscribers if self.indicate else self.device.notify_subscribers
        count = 0
        while True:
            await asyncio.sleep(self.interval)
            await send(self.characteristic, struct.pack("<I", count))
            count += 1


class L2capServer:
    """Accepts channels that do what their first byte says, like ios-test-peripheral."""

    def __init__(self, device):
        self.received = 0
        self.server = device.create_l2cap_server(LeCreditBasedChannelSpec(), self.on_channel)

    def on_channel(self, channel):
        mode = None
        received = 0

        async def send_pattern():
            channel.write(bytes(i % 251 for i in range(100_000)))
            await channel.drain()
            # Data that's still on its way would be discarded, including by Android if the app
            # hasn't read it yet. This is long enough for the test that's slow to read.
            await asyncio.sleep(4)
            await channel.disconnect()

        def on_data(data):
            nonlocal mode, received
            received += len(data)
            if mode is None and data:
                mode, data = data[:1], data[1:]
                if mode == b"s":
                    self.task = asyncio.create_task(send_pattern())
            if mode == b"e" and data:
                channel.write(data)

        def on_close():
            self.received = received

        channel.sink = on_data
        channel.on(channel.EVENT_CLOSE, on_close)


def refuse(code):
    def callback(*_):
        raise ATT_Error(code)

    return callback


async def main():
    async with await open_transport("android-netsim:name=BlueyTest") as transport:
        address = hci.Address("F0:12:34:56:78:9B")
        device = Device.with_hci("BlueyTest", address, transport.source, transport.sink)
        echo = bytearray(b"initial")

        def set_echo(_connection, value):
            echo[:] = value

        notify = Counter(device, test_uuid(0x0005), Characteristic.Properties.NOTIFY, 0.2, False)
        indicate = Counter(device, test_uuid(0x0006), Characteristic.Properties.INDICATE, 1, True)
        # Bumble only supports including services with 16-bit UUIDs
        included = Service(
            UUID("FFF0"),
            [Characteristic(test_uuid(0x0011), READ, READABLE, b"included")],
            primary=False,
        )
        characteristics = [
            Characteristic(test_uuid(0x0002), READ, READABLE, b"bluey-read"),
            Characteristic(
                test_uuid(0x0003),
                READ | WRITE | Characteristic.Properties.EXTENDED_PROPERTIES,
                READABLE | WRITEABLE,
                CharacteristicValue(read=lambda _: bytes(echo), write=set_echo),
                [
                    Descriptor(UUID("2900"), READABLE, b"\x01\x00"),
                    Descriptor(UUID("2901"), READABLE, b"Echo value"),
                ],
            ),
            Characteristic(
                test_uuid(0x0004),
                Characteristic.Properties.WRITE_WITHOUT_RESPONSE,
                WRITEABLE,
                CharacteristicValue(write=set_echo),
            ),
            notify.characteristic,
            indicate.characteristic,
            Characteristic(
                test_uuid(0x0007),
                READ | WRITE,
                READABLE | WRITEABLE,
                CharacteristicValue(
                    read=refuse(ErrorCode.READ_NOT_PERMITTED),
                    write=refuse(ErrorCode.WRITE_NOT_PERMITTED),
                ),
            ),
        ]
        device.add_service(Service(UUID("180D"), []))
        device.add_service(included)
        device.add_service(
            Service(test_uuid(0x0001), characteristics, included_services=[included])
        )

        l2cap = L2capServer(device)
        psm = struct.pack("<H", l2cap.server.psm)
        read_received = CharacteristicValue(read=lambda _: struct.pack("<I", l2cap.received))
        device.add_service(
            Service(
                test_uuid(0x0020),
                [
                    Characteristic(test_uuid(0x0021), READ, READABLE, psm),
                    Characteristic(test_uuid(0x0022), READ, READABLE, read_received),
                ],
            )
        )

        await device.power_on()
        # LE flags, complete 16-bit UUID list (Heart Rate), local name.
        await device.start_advertising(
            advertising_data=bytes.fromhex("02010603030d180a09") + b"BlueyTest",
            auto_restart=True,
        )
        # The runner keeps stdin open for the lifetime of the fixture. EOF also
        # shuts it down if the test fails. Press Enter when running by hand.
        print("Advertising BlueyTest", flush=True)
        await asyncio.to_thread(sys.stdin.readline)
        await device.power_off()


if __name__ == "__main__":
    asyncio.run(main())
