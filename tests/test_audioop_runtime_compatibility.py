"""Compare the Python 3.13+ audioop replacement with Python 3.11 codec results."""

import audioop
import hashlib
from importlib import metadata
import struct
import sys


def test_audioop_codec_and_pcm_reference_vectors():
    if sys.version_info >= (3, 13):
        assert metadata.version("audioop-lts") == "0.3.1"

    pcm = struct.pack(
        "<12h", -32768, -30000, -12000, -4000, -1, 0,
        1, 100, 4000, 12000, 30000, 32767,
    )
    stereo = b"".join(
        struct.pack("<hh", sample, -sample if sample != -32768 else 32767)
        for sample in struct.unpack("<12h", pcm)
    )
    outputs = {
        "lin2ulaw": audioop.lin2ulaw(pcm, 2),
        "ulaw2lin": audioop.ulaw2lin(bytes(range(256)), 2),
        "lin2alaw": audioop.lin2alaw(pcm, 2),
        "alaw2lin": audioop.alaw2lin(bytes(range(256)), 2),
        "byteswap": audioop.byteswap(pcm, 2),
        "reverse": audioop.reverse(pcm, 2),
        "bias": audioop.bias(pcm, 2, 1000),
        "mul": audioop.mul(pcm, 2, 0.5),
        "tomono": audioop.tomono(stereo, 2, 1.0, 0.0),
    }
    expected = {
        "lin2ulaw": "fd46325b0833999c1a7e03449e312b04207d4ea478e6fd15ca6de9c39bc98b11",
        "ulaw2lin": "3dab54339e520bb2c924826e3b72a917a2b612e9fd12fc867500f1d983a75827",
        "lin2alaw": "d3d50b2e3ded479a98a1925e23cbf4a06225610f3483968d266943009d52be65",
        "alaw2lin": "e04788d110e58ff8c70c93b8480190d973e3b67876b6119abbaec766cc75c174",
        "byteswap": "8eeb2ffba4a40ca8c1af6a24251c36374b9d1d24b0f107d268479b1a40aab1a9",
        "reverse": "be0e41bc45d868cb056ac8edf2b04e01e477b01b1819727fe58afe9a6cf2461f",
        "bias": "b4d0fecf1f85e8a9c3699fc7182d29165f0c53c70ffbac77abc02e56c913f447",
        "mul": "0c36f9007ae9c58af677896ddad18be0ef5ab5343cc332e35fa5950de6ce611a",
        "tomono": "c81ced9feac8a3595d5acea9b7ff829c88e5dfa03a5f8214b8a0b3f142aa7766",
    }
    assert {key: hashlib.sha256(data).hexdigest() for key, data in outputs.items()} == expected
    assert (audioop.rms(pcm, 2), audioop.avg(pcm, 2)) == (18857, 8)

    first, state = audioop.ratecv(pcm[:12], 2, 1, 8000, 16000, None)
    second, _state = audioop.ratecv(pcm[12:], 2, 1, 8000, 16000, state)
    assert hashlib.sha256(first + second).hexdigest() == (
        "1b2499d7028ca66524ea76c0f9fb51b78b1105ba31b99d231b05a23675b3b887"
    )
