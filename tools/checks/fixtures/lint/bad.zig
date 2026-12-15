const unused_value: u8 = 0;

pub fn hasValue() bool {
    var x: u8 = undefined;
    _ = &x;
    if (1 == 1) return true;
    return false;
}

pub fn fail() void {
    @panic("bad");
}

pub fn inferredError() !void {}

pub fn swallowError(res: error{Fail}!void) void {
    res catch {};
    if (res) |_| {} else |_| {}
}
