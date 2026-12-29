# Three GraalJS classes, modified

The standard plugin carries three classes of GraalJS (Graal.js) **25.0.5.1** in a modified form. They
replace the originals in the plugin's jar. Everything else of GraalJS is used as released.

- Upstream: https://github.com/oracle/graaljs, tag [`vm-25.0.5.1`](https://github.com/oracle/graaljs/tree/vm-25.0.5.1),
  under `graal-js/src/com.oracle.truffle.js/src/`.
- Licence: the Universal Permissive License 1.0, as upstream ([UPL-1.0.txt](UPL-1.0.txt)). Oracle's
  header is kept exactly as it is. A second comment below it says what was modified and why.

| File | What changes |
|---|---|
| `com/oracle/truffle/js/runtime/array/dyn/AbstractWritableArray.java` | Before an array's backing block grows by a step to a new block of `LargeBlocks.ASKED_FROM` bytes or more (half a G1 region less its header when that is under 1 MB, else 1 MB), the step is asked of the script's working memory: the new block and the old one, both held while the copy runs. |
| `com/oracle/truffle/js/builtins/ArrayBufferPrototypeBuiltins.java` | `ArrayBuffer.prototype.transfer` to a larger length makes its new bytes through `JSArrayBuffer` (below), so they are asked for as those of a new ArrayBuffer of that length. |
| `com/oracle/truffle/js/runtime/builtins/JSArrayBuffer.java` | Before the bytes of an ArrayBuffer of `LargeBlocks.ASKED_FROM` bytes or more are made, they are asked of the script's working memory. Typed arrays make theirs this way too. |

## Why

A script that keeps pushing numbers onto one array grows it in steps, and one step needs the new
block and the old one at once. On a small server that single allocation can be larger than
everything still free, and the same goes for one large typed array or ArrayBuffer. The server then
runs out of memory and exits, which stops every flow on it. No check from outside the script can
stop a single allocation.

With these three classes, such a block is first asked of the node's working memory
(`com.modcron.nodes.standard.LargeBlocks`). That is the share the server can give the node at that
moment, so there is no fixed figure. When the share cannot give the block, even after one
collection, the script ends with a `RangeError` in words, and the server goes on. Blocks under
`LargeBlocks.ASKED_FROM` (half a G1 region less its header when that is under 1 MB, else 1 MB) are not asked
for: from half a region a block is humongous under G1, outside the young generation, and the memory watch
would not see many of them fill the heap.

## The diff

[`graaljs-vm-25.0.5.1.diff`](graaljs-vm-25.0.5.1.diff) is the whole change against the tag. To check it:

```
git clone --depth 1 --branch vm-25.0.5.1 https://github.com/oracle/graaljs
cd graaljs && git apply --check /path/to/graaljs-vm-25.0.5.1.diff
```

## How it is built

`pom.xml` adds `third-party/graaljs-patched/src` as a second source root of the main compile. The
three classes are compiled with the plugin into `target/classes`. When the shaded jar is made, the
project's own classes come first, so these replace the copies from `org.graalvm.js:js-language`.

## On a GraalJS upgrade

Each modified class has a `MODCRON_PATCH` field that names the GraalJS version it was made from.
`GraalJsModifiedTest` fails when that version differs from `graalvm.version` in `pom.xml`, or when
the classes in use are not the modified ones. For a new version:

1. Take the three files from the new tag.
2. Apply the change again, by hand or with the diff.
3. Make the diff again.
4. Set the version in the three `MODCRON_PATCH` fields.
