from scapy.all import Packet, Ether, srp1, bind_layers
from scapy.fields import ByteField, SignedIntField

from util.calculator import Op, Calculator, CalculatorTester

TYPE_CALC = 0x1234
IFACE = "eth0"


def to_i32(x):
    """
    Convert Python int to signed 32-bit integer.
    Example:
      2147483648  -> -2147483648
      4294967295  -> -1
    """
    x = int(x) & 0xffffffff
    if x & 0x80000000:
        return x - 0x100000000
    return x


class Calc(Packet):
    name = "Calc"
    fields_desc = [
        ByteField("op", 0),
        SignedIntField("a", 0),
        SignedIntField("b", 0),
    ]


bind_layers(Ether, Calc, type=TYPE_CALC)


class MyCalculator(Calculator):
    def exec(self, op: Op, a: int = 0, b: int = 0):
        op_code = int(op.value) if hasattr(op, "value") else int(op)

        pkt = (
            Ether(dst="ff:ff:ff:ff:ff:ff", type=TYPE_CALC)
            / Calc(
                op=op_code,
                a=to_i32(a),
                b=to_i32(b),
            )
        )

        resp = srp1(
            pkt,
            iface=IFACE,
            timeout=2,
            verbose=False,
        )

        if resp is None or not resp.haslayer(Calc):
            raise TimeoutError("No calculator response received from switch")

        return to_i32(resp[Calc].a)


if __name__ == "__main__":
    c = MyCalculator()
    CalculatorTester().test(c)