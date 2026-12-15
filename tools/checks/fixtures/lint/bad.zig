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

fn mayFail() error{Fail}!void {
    return error.Fail;
}

pub fn swallowError() void {
    mayFail() catch {};
}

pub fn swallowElseError() void {
    if (mayFail()) |_| {} else |_| {}
}
