`metrics.Options.global_tags` now work with a custom handler: the SDK adds them to every metric the handler receives, and `Client.init` and `Client.connect` no longer return `error.InvalidOptions` for that combination.
A standalone activity's `ctx.metrics()` no longer carries an empty `workflow_type` attribute; an activity of a workflow still carries its workflow's type.
