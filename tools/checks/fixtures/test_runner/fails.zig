//! A test that fails with a named error, for the check that the test runner prints the
//! error's name in the build runner's mode (tools/checks/test_failure_name.zig).

test "returns a named error" {
    return error.NamedByTheRunner;
}
