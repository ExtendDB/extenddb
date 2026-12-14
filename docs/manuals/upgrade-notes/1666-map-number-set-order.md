### PartiQL refuses the first written number set of a map, and names a parameter inside a set

**What changed** (#1666). When a PartiQL map literal holds two number sets that each repeat a value, such as `{'z': <<1.0, 1>>, 'a': <<1, 1.0>>}`, the refusal named the member that sorts first by name (`root.a`). It now names the member written first (`root.z`), as DynamoDB does. A parameter written after a member of a set literal, such as `<<1, ?, 1>>`, is now refused with `Unsupported data type: Parameter under key root at <position>`, where it was refused with the bag text `Unsupported data type in Bag. DynamoDB only supports either numbers or strings in bags`. A parameter written as the first member of a set keeps the bag text.

**Who is affected.** Clients that match the path or the text of these two refusals. The statements refused do not change.
