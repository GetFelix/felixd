- On Linux each worker puts itself in a sandbox before it reads anything from the agent:
  `no_new_privs`, a Landlock ruleset that grants no filesystem or network right, and a
  seccomp filter that kills it on any system call outside a short list. `--workers
  required` refuses to start, and refuses any worker, without all three; `on` logs what
  is missing. The agent makes itself undumpable once it runs workers (#379).
