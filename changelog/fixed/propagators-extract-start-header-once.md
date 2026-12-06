A worker with payload codecs called each context propagator's `extract` twice for a run's start header on the run's first activation; it now calls it once.
A workflow's signal to its own workflow ID converts its arguments with the run's workflow type in `converter.Context`, as its codecs already did; the converter hooks got an empty type before.
