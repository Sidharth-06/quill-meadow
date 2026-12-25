"""Small random apps that start healthy: a chain of services with settings, a secret and sometimes a volume.

Every app is a list of manifests as plain dicts, in the order they are applied. Everything a container reads exists,
every Service finds its pods, and every probe looks at the port the container serves, so whatever goes wrong later
comes from a change, not from the app.
"""

from __future__ import annotations

import base64
import random

IMAGES = ("busybox:1.36", "nginx:1.27-alpine", "registry.k8s.io/pause:3.10")
SERVING = IMAGES[:2]  # images that serve a port, so they can be probed and put behind a Service

NOUNS = ("amber", "birch", "cedar", "delta", "ember", "fjord", "garnet", "harbor", "iris", "juniper", "kestrel",
         "linden", "maple", "nectar", "onyx", "pebble", "quartz", "raven", "sable", "thistle", "umber", "willow")
ROLES = ("web", "api", "worker", "cache", "store", "gate", "feed", "index")
SETTINGS = ("MODE", "LEVEL", "REGION", "TIMEOUT_MS", "POOL_SIZE", "UPSTREAM", "FLAGS", "RETRIES")
SECRET_KEYS = ("TOKEN", "PASSWORD", "API_KEY", "SIGNING_KEY")


def _meta(name: str, namespace: str, labels: dict | None = None) -> dict:
    m = {"name": name, "namespace": namespace}
    if labels:
        m["labels"] = labels
    return m


def _container(rng: random.Random, name: str, image: str, port: int) -> dict:
    request = rng.choice((16, 24, 32, 48, 64))
    cpu = rng.choice((10, 20, 50, 100))
    c = {
        "name": name,
        "image": image,
        "ports": [{"containerPort": port, "name": "serve"}],
        "resources": {"requests": {"memory": f"{request}Mi", "cpu": f"{cpu}m"},
                      "limits": {"memory": f"{request * rng.choice((1, 2, 3, 4))}Mi", "cpu": f"{cpu * 2}m"}},
        "readinessProbe": {"tcpSocket": {"port": port}, "periodSeconds": 5, "failureThreshold": 3},
    }
    if image.startswith("busybox"):
        c["command"] = ["sh", "-c", f"mkdir -p /tmp/www && echo ok > /tmp/www/index.html && exec httpd -f -p {port} -h /tmp/www"]
    return c


def make_app(rng: random.Random, namespace: str, storage: bool = True) -> list[dict]:
    """A random healthy app in ``namespace``: Namespace, ConfigMaps, Secret, PVC (when ``storage``), Deployments,
    Services. Secrets use ``data``: with ``stringData`` a removed key would stay in the live object after an apply."""
    prefix = rng.choice(NOUNS)
    roles = rng.sample(ROLES, rng.randint(1, 4))
    manifests: list[dict] = [{"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": namespace}}]

    configmaps: dict[str, list[str]] = {}
    for i in range(rng.randint(0, 2)):
        name = f"{prefix}-settings-{i}"
        keys = rng.sample(SETTINGS, rng.randint(1, 4))
        configmaps[name] = keys
        manifests.append({"apiVersion": "v1", "kind": "ConfigMap", "metadata": _meta(name, namespace),
                          "data": {k: str(rng.randint(1, 999)) for k in keys}})
    secret: tuple[str, list[str]] | None = None
    if rng.random() < 0.5:
        name, keys = f"{prefix}-keys", rng.sample(SECRET_KEYS, rng.randint(1, 3))
        secret = (name, keys)
        manifests.append({"apiVersion": "v1", "kind": "Secret", "metadata": _meta(name, namespace), "type": "Opaque",
                          "data": {k: base64.b64encode(f"v{rng.randint(1000, 9999)}".encode()).decode() for k in keys}})
    claim = None
    if rng.random() < 0.3 and storage:
        claim = f"{prefix}-data"
        manifests.append({"apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": _meta(claim, namespace),
                          "spec": {"accessModes": ["ReadWriteOnce"], "storageClassName": "standard",
                                   "resources": {"requests": {"storage": "1Gi"}}}})

    deployments, services = [], []
    for i, role in enumerate(roles):
        name = f"{prefix}-{role}"
        labels = {"app": name}
        image = rng.choice(SERVING)
        port = 80 if image.startswith("nginx") else rng.choice((8080, 8081, 9000, 3000))
        c = _container(rng, role, image, port)
        env = []
        for cm, keys in configmaps.items():
            if rng.random() < 0.6:
                key = rng.choice(keys)
                env.append({"name": key, "valueFrom": {"configMapKeyRef": {"name": cm, "key": key}}})
            elif rng.random() < 0.3:
                c.setdefault("envFrom", []).append({"configMapRef": {"name": cm}})
        if secret and rng.random() < 0.6:
            key = rng.choice(secret[1])
            env.append({"name": key, "valueFrom": {"secretKeyRef": {"name": secret[0], "key": key}}})
        if i + 1 < len(roles):
            env.append({"name": "NEXT", "value": f"{prefix}-{roles[i + 1]}"})
        if env:
            c["env"] = env
        pod = {"containers": [c]}
        if claim and i == len(roles) - 1:
            c["volumeMounts"] = [{"name": "data", "mountPath": "/data"}]
            pod["volumes"] = [{"name": "data", "persistentVolumeClaim": {"claimName": claim}}]
        deployments.append({"apiVersion": "apps/v1", "kind": "Deployment", "metadata": _meta(name, namespace, labels),
                            "spec": {"replicas": rng.randint(1, 3), "selector": {"matchLabels": labels},
                                     "template": {"metadata": {"labels": labels}, "spec": pod}}})
        if i + 1 < len(roles) or rng.random() < 0.5:
            services.append({"apiVersion": "v1", "kind": "Service", "metadata": _meta(name, namespace),
                             "spec": {"selector": dict(labels),
                                      "ports": [{"name": "serve", "port": port, "targetPort": port}]}})
    return manifests + deployments + services
