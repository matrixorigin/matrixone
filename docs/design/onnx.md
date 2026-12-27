# Running an ONNX model from SQL

`onnx_run(model, input, input_shape, output_shape)` returns JSON. Pass a model
as `VARBINARY` bytes or a `DATALINK`. Supply the input values as a JSON array.
The dimensions and element type must match the model.

```sql
SELECT onnx_run(
    CAST('file://$resources/onnx/sum_and_difference.onnx' AS DATALINK),
    '[0.2,0.3,0.6,0.9]',
    '{"dim":[1,1,4],"dtype":"float32"}',
    '{"dim":[1,1,2],"dtype":"float32"}'
);
```

Here `$resources` is the distributed test fixture root. The
[SQL cases](../../test/distributed/cases/function/onnx_run.sql) include the
same model passed as bytes and a model with several named outputs.

A NULL model, input or input shape produces SQL NULL. A NULL **output shape**
requests the named model outputs, including supported non-tensor outputs.
With an explicit output shape, the tensor result is a JSON array. Invalid
shapes and runtime errors propagate to the caller.

## Ownership and limits

The [SQL operator](../../pkg/sql/plan/function/func_builtin_onnx.go) owns a
session per bound expression. It loads the first model on demand and reuses
it for constant input or an unchanged model argument. Switching models,
resetting the expression and freeing it release the old session. Shape
caches also belong to the expression.

The [runtime loader](../../pkg/mlai/onnx/onnx.go) checks `MO_ONNXRUNTIME_LIB`,
the executable layout and the system library paths. Initialization is lazy.
Test actual inference to establish availability on a deployment.

The [session](../../pkg/mlai/onnx/session.go) limits models to 64 MiB.
The [shape checks](../../pkg/mlai/onnx/shape.go) limit a tensor to 1,048,576
elements and 64 MiB. The SQL operator separately checks the encoded result
against `types.MaxBlobLen`. These limits do not bound all native allocations.

The [original proposal](https://github.com/matrixorigin/matrixone/blob/6888722a40e1104a94cd3371a9dcdca00bc7c363/docs/design/onnx.md) and [implementation plan](https://github.com/matrixorigin/matrixone/blob/6888722a40e1104a94cd3371a9dcdca00bc7c363/docs/design/onnx-impl-plan.md) record the design
history. The [function execution contract](function-execution-testing.md)
covers the current registration and lifecycle.
