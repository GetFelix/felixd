# numeric

A test fixture of [contract 0.2](../../wit/0.2/workload.wit) that does floating point arithmetic,
for the cross instruction set replay (#62). It trains a tiny linear model and outputs the raw bits
of every result, so a NaN whose sign or payload bits differ between two hosts shows up as a
different output. Its state is the model, snapshotted bit for bit as one chunk.

The first byte of an input picks what it does:

- `0`, then eight little-endian `f32` features and an `f32` target: one training step. The output
  is the bits of the prediction and of a set of probes (square root, division, `min`, `max`,
  rounding, conversion between `f32` and `f64`, overflow), each with operands that can be zero,
  infinite or NaN.
- `1`, then a little-endian `u32` count: that many iterations of a floating point loop, which
  spends fuel in proportion. The output is the bits of the result.
- `2`, then a little-endian `u32` count: allocates and keeps that many 64 KiB pages, which grows
  linear memory. The output is the total kept, in bytes.

Any other input is rejected with code 1.

`cargo run -p felixd-runtime --example determinism` drives it; see the Lessons from Barrelfish part of
[../../docs/design.md](../../docs/design.md).
