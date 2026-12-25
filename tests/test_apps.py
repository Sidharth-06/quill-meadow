import random

from rec.apps import IMAGES, make_app


def kinds(ms):
    return [m["kind"] for m in ms]


def test_app_is_self_consistent_for_many_seeds():
    for seed in range(200):
        ms = make_app(random.Random(seed), "ns-a")
        assert ms[0] == {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "ns-a"}}
        assert all(m["metadata"].get("namespace", "ns-a") == "ns-a" for m in ms[1:])
        cms = {m["metadata"]["name"]: set(m["data"]) for m in ms if m["kind"] == "ConfigMap"}
        secrets = {m["metadata"]["name"]: set(m["data"]) for m in ms if m["kind"] == "Secret"}
        assert all("stringData" not in m for m in ms if m["kind"] == "Secret")
        deps = [m for m in ms if m["kind"] == "Deployment"]
        assert 1 <= len(deps) <= 4
        for d in deps:
            tpl = d["spec"]["template"]
            assert d["spec"]["selector"]["matchLabels"].items() <= tpl["metadata"]["labels"].items()
            for c in tpl["spec"]["containers"]:
                assert c["image"] in IMAGES
                for e in c.get("env", []):
                    ref = e.get("valueFrom", {})
                    if "configMapKeyRef" in ref:
                        r = ref["configMapKeyRef"]
                        assert r["key"] in cms[r["name"]]
                    if "secretKeyRef" in ref:
                        r = ref["secretKeyRef"]
                        assert r["key"] in secrets[r["name"]]
                for e in c.get("envFrom", []):
                    if "configMapRef" in e:
                        assert e["configMapRef"]["name"] in cms
                    if "secretRef" in e:
                        assert e["secretRef"]["name"] in secrets
                lim, req = c["resources"]["limits"], c["resources"]["requests"]
                assert int(lim["memory"].rstrip("Mi")) >= int(req["memory"].rstrip("Mi"))
                port = c["ports"][0]["containerPort"]
                assert c["readinessProbe"]["tcpSocket"]["port"] == port
        for s in (m for m in ms if m["kind"] == "Service"):
            assert any(s["spec"]["selector"].items() <= d["spec"]["template"]["metadata"]["labels"].items() for d in deps)
        claims = {m["metadata"]["name"] for m in ms if m["kind"] == "PersistentVolumeClaim"}
        for d in deps:
            for v in d["spec"]["template"]["spec"].get("volumes", []):
                if "persistentVolumeClaim" in v:
                    assert v["persistentVolumeClaim"]["claimName"] in claims


def test_apps_vary():
    shapes = {tuple(kinds(make_app(random.Random(s), "x"))) for s in range(50)}
    assert len(shapes) >= 5


def test_same_seed_same_app():
    assert make_app(random.Random(7), "x") == make_app(random.Random(7), "x")


def test_no_volume_claims_when_storage_is_off():
    for seed in range(300):
        ms = make_app(random.Random(seed), "x", storage=False)
        assert not any(m["kind"] == "PersistentVolumeClaim" for m in ms)
