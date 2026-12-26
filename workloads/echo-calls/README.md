# echo-calls

A test workload that takes calls (#457) and answers each with its body in
upper case, under the answer key of the caller the broker recorded. A call
appended after its `by` is answered `expired`, and one whose `by` is further
off than ten minutes `refused`. It keeps no state, so the same call twice is
answered twice with the same answer under the same key, which the cache keeps
once. A real workload keeps the ids it took up, as the SDK (#458) does.
