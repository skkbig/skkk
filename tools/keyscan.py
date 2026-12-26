"""只读枚举 BLE 水/电表的 TX 异或密钥（适用于 20 字节回包的电表协议）。

原理：请求帧固定为 5 字节明文 [01, t, 00, sum, t^0x08]，整帧按单字节 key 异或后
写入 TX 特征；表回包 20 字节，把每字节异或 (wire[0]^0x01) 后应为
[01, t, 10, ..., 校验?]。逐个尝试 0..255 共 256 个 key，谁收到合法回包就是谁。

所有候选帧都是 len=0、无 body 的只读请求，不会发送任何控制/充值/拉合闸命令。

用法：
    python tools/keyscan.py <MAC> [每次等待秒数，默认 0.25]
"""
import asyncio
import sys

from bleak import BleakClient

RX = "49535343-1e4d-4bd9-ba61-23c647249616"
TX = "49535343-8841-43f4-a8d4-ecbe34729bb3"

if len(sys.argv) < 2:
    print(__doc__)
    sys.exit(1)
MAC = sys.argv[1]
DELAY = float(sys.argv[2]) if len(sys.argv) > 2 else 0.25


def base_frame(t: int) -> bytes:
    b = [1, t & 255, 0]
    b.append((0x10 + sum(b)) & 255)
    b.append(t ^ 0x08)
    return bytes(b)


def decode_auto(wire: bytes):
    if len(wire) != 20:
        return None
    key = wire[0] ^ 0x01
    d = bytes(b ^ key for b in wire)
    if d[2] != 0x10 or not (0 <= d[1] <= 255):
        return None
    r = int.from_bytes(d[7:11], "big") / 100.0
    t = int.from_bytes(d[11:15], "big") / 100.0
    return key, d[1], r, t


async def main():
    got = asyncio.Event()
    packets = []

    def on_notify(_, data: bytearray):
        packets.append(bytes(data))
        got.set()

    async with BleakClient(MAC, timeout=12.0) as client:
        await client.start_notify(RX, on_notify)
        print(f"已连接 {MAC}，Notify 已订阅，延时 {DELAY}s，开始枚举 256 个 XOR key")
        for t in (0x00, 0xC1):
            base = base_frame(t)
            print(f"--- 基础帧 t={t:02X}: {base.hex().upper()} ---")
            for key in range(256):
                frame = bytes(b ^ key for b in base)
                got.clear()
                await client.write_gatt_char(TX, frame, response=False)
                try:
                    await asyncio.wait_for(got.wait(), timeout=DELAY)
                    for wire in packets:
                        dec = decode_auto(wire)
                        print(f"  ★ key={key:02X} 发出 {frame.hex().upper()} "
                              f"→ 回包 {wire.hex(' ').upper()} → 解码 {dec}")
                        if dec:
                            print(f"  协议已找到：tx_key=0x{key:02X}")
                            await client.stop_notify(RX)
                            return
                    packets.clear()
                except asyncio.TimeoutError:
                    pass
                if key % 32 == 31:
                    print(f"  已扫 0x{key - 31:02X}..0x{key:02X}")
        await client.stop_notify(RX)
    print("256 个 key 均未触发合法回包")


if __name__ == "__main__":
    asyncio.run(main())
