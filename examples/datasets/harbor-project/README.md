# Harbor project example

A complete Harbor-format dataset (`harbor.yaml`, `metric.py`, `score_types.json`, and self-contained task environments with Dockerfiles) that runs in both plain Harbor and Valkyrie.

## Run on Valkyrie

```bash
valk dataset push examples/harbor-project ./examples/datasets/harbor-project --tag v1

valk run start --agent oracle --dataset examples/harbor-project@v1 --follow
```

## Run locally with Harbor

```bash
cd examples/datasets/harbor-project
harbor run -c harbor.yaml
```
