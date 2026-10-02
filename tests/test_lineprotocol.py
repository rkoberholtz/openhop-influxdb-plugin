from openhop_influxdb_plugin.lineprotocol import Point, encode, seconds_to_ns


def test_basic_encoding_sorted_and_float_numbers():
    line = encode(Point("m", {"b": 2, "a": 1.5, "ok": True}, {"z": "1", "a": "x"}, 123))
    assert line == "m,a=x,z=1 a=1.5,b=2.0,ok=true 123"


def test_escaping():
    p = Point("my meas,x", {"f k": 'he said "hi"\\\nbye'}, {"t,k": "v=a b"}, 1)
    assert encode(p) == r'my\ meas\,x,t\,k=v\=a\ b f\ k="he said \"hi\"\\\nbye" 1'


def test_default_tags_and_point_tags_override():
    line = encode(Point("m", {"v": 1}, {"repeater": "b"}, 1), {"repeater": "a", "x": "y"})
    assert line == "m,repeater=b,x=y v=1.0 1"


def test_empty_tags_and_nonfinite_fields_dropped():
    assert encode(Point("m", {"v": 1, "n": float("nan")}, {"e": "", "s": "  "}, 1)) == "m v=1.0 1"
    assert encode(Point("m", {"n": float("inf")}, {}, 1)) is None
    assert encode(Point("m", {}, {}, 1)) is None


def test_tag_newlines_collapsed():
    assert encode(Point("m", {"v": 1}, {"t": "a\nb"}, 1)) == r"m,t=a\ b v=1.0 1"


def test_seconds_to_ns_is_stable():
    ts = 1727870000.123456
    assert seconds_to_ns(ts) == 1727870000123456000
    assert seconds_to_ns(ts) == seconds_to_ns(float(repr(ts)))
