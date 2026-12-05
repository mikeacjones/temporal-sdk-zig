`Client.acquireConnection`, `Client.acquireConnectionUnless` and `Client.releaseConnection` hold the client's current connection so that a `Client.reconnect` doesn't free it while it is in use.
