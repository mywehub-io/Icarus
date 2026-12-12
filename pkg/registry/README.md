# registry

`github.com/wehubfusion/Icarus/pkg/registry` reads the WeHub interface registry from a protobuf
descriptor set and checks it. `cmd/wehub-registry` runs the checks.

```bash
go install github.com/wehubfusion/Icarus/cmd/wehub-registry@<version>

# in a protos checkout, at a PR's head and at its target
buf build --as-file-descriptor-set -o head.binpb
wehub-registry lint --head head.binpb --base base.binpb --error-format json
```

`lint` writes one finding a line, in buf's text form or, with `--error-format json`, buf's JSON
form (`path`, `start_line`, `start_column`, `end_line`, `end_column`, `type`, `message`). Paths are
import paths, such as `wehub/run/units/v1/units.proto`. It exits 0 when it finds nothing, 100 when
it reports findings, 1 when it can't read a set and 2 on a usage error.

## The registry

The registry is custom options in protos `interfaces/wehub/registry/v1`:

- Each interface version is a package, `wehub.<id>`, that sets the `(wehub.registry.v1.interface)`
  option once, in the file named after the ID's last name segment:
  `wehub/run/node_events/v1/node_events.proto` for `run.node_events.v1`.
- The group `legacy` holds aliases: `legacy.hermes.v1` stands for the legacy package `hermes` in
  protos `services/`, which its `package` key names.
- A move carries legacy services into an interface, wire for wire, and names them in `moved_from`.
- Each component is a value of `wehub.registry.v1.Component.Value` with the `(component)` option.
- Every key carries the `(meta)` option: what it records (`concept`), what its absence means
  (`absent`, where `required` means it must be set) and how it may change once its entry has
  merged (`change`: `FROZEN`, `ADD_ONLY`, `NARROWING` or `FREE`).

The package decodes all of it with the types the set itself defines, so a new key, component or
vocabulary value needs no release of this package. A new change class does: until then `lint`
reports the class and compares nothing on its keys.

## Rules

Without `--base`, `lint` checks the head alone. With it, it also compares the head with the base,
under the base's change classes, so a PR can't relax a key and change it at once.

| Rule | Reports |
|---|---|
| `REGISTRY_ID` | An interface package whose name isn't `wehub.<group>.<name>.v<major>`, in lower snake case. |
| `REGISTRY_UNREGISTERED` | An interface package without the option, or a legacy package without an alias. |
| `REGISTRY_OPTION_COUNT` | A package that sets the option in more than one file. |
| `REGISTRY_DIRECTORY` | An option outside its ID's file. |
| `REGISTRY_REQUIRED_KEY` | A required key that isn't set. |
| `REGISTRY_UNKNOWN_VALUE` | An enum key that holds a value its vocabulary doesn't define, or `UNSPECIFIED`. |
| `REGISTRY_PARTIES` | The owner listed as a party, or a party listed twice. |
| `REGISTRY_FEATURES` | A feature name that isn't lower snake case, or is listed twice. |
| `REGISTRY_SUPERSEDES` | An entry that isn't a registered ID or `<alias ID>/<Service>` naming a service of the alias's package, or an interface that supersedes itself. |
| `REGISTRY_ALIAS` | A `legacy` package that isn't one alias of its legacy package (no `package` key, another ID than the package gives, a second alias, definitions besides the option, or `moved_from`), or a `package` key outside `legacy`. |
| `REGISTRY_ALIAS_MISSING` | An alias whose legacy package isn't in the set. |
| `REGISTRY_MOVE` | A `moved_from` entry that isn't a legacy service, a service that has moved already, or a move whose owner isn't the owner of the service's alias. |
| `REGISTRY_MOVE_WIRE` | A move that doesn't keep the wire of a legacy service it carries (below). |
| `REGISTRY_MOVED_SERVICE_DEPRECATED` | A legacy service that has moved and isn't marked `deprecated`. |
| `REGISTRY_MOVED_SERVICE_GROWS` | An RPC added to a legacy service that has moved. Needs a base. |
| `REGISTRY_COMPONENT` | A component without the `(component)` option, not in upper snake case, exempt without a reason or gated with one; with a base, renumbered, or its number reused. |
| `REGISTRY_META` | A key whose `(meta)` option is missing, incomplete or names an unknown change class; with a base, a key whose change class changed. |
| `REGISTRY_KEY_CHANGED` | A `FROZEN` key that changed, unset to set included. Needs a base. |
| `REGISTRY_KEY_SHRANK` | An `ADD_ONLY` key that lost a value. Needs a base. |
| `REGISTRY_KEY_NARROWED` | A `NARROWING` key that lost a value, which is safe only once nothing in any window uses it. Needs a base. |
| `REGISTRY_DELETED` | An interface or component that the base has and the head doesn't, or an interface that lost its option. Needs a base. |

A move keeps the wire of each legacy service it carries. Each legacy service pairs with the
interface's service of the same name or, when one of each is left over, with that one. The
interface may add RPCs, fields and enum values. It keeps:

- every RPC's name and streaming, and every HTTP annotation, though an RPC that had none may gain
  one;
- every field's number, name, JSON name, type, cardinality and oneof;
- every enum value's number and name, because REST JSON writes enum values by name;
- well-known and googleapis types as they are.

Message and enum names may change, because no type name is on the wire.

## Tests

`testdata/base` is a small protos tree. Each directory in `testdata/cases` lays its files over it,
and its `DELETE` file lists paths to remove. `testdata/gen.sh` builds `testdata/sets` from them with
buf, and the tests compare each case's findings against base with `testdata/golden`. After
changing a tree, run `testdata/gen.sh`, then
`go test ./pkg/registry -run TestCases -update`, and read the golden files' diff.
