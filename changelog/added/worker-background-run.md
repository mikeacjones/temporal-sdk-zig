`Worker.runInBackground` reserves a new run before scheduling it so `waitUntilRunning` can wait for that run on a reused Worker.
