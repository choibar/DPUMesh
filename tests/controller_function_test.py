#!/usr/bin/env python3
"""The controller's function= records from DRA allocations of host SFs."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "controller"))
import dpumesh_controller as c  # noqa: E402

A, B = "aaaaaaaa-1234-1234-1234-123456789abc", "bbbbbbbb-1234-1234-1234-123456789abc"


def pod(uid, name, labels=None, annotations=None, phase="Running", node="jet2"):
    return {
        "metadata": {
            "uid": uid,
            "name": name,
            "namespace": "bench",
            "labels": labels or {},
            "annotations": annotations or {},
        },
        "spec": {"nodeName": node},
        "status": {"phase": phase, "podIP": "10.244.0.9"},
    }


def service(name, selector):
    return {"metadata": {"name": name, "namespace": "bench"}, "spec": {"selector": selector}}


def claim(device, *uids, driver=c.FUNCTION_DRIVER):
    return {
        "metadata": {"namespace": "bench", "name": f"claim-{device}"},
        "status": {
            "allocation": {
                "devices": {
                    "results": [
                        {"driver": driver, "pool": "jet2", "device": device, "request": "sf"}
                    ]
                }
            },
            "reservedFor": [{"resource": "pods", "name": "p", "uid": u} for u in uids],
        },
    }


def main():
    pods = [pod(A, "server", {"app": "echo"}), pod(B, "client", {"app": "load"})]
    services = [service("echo", {"app": "echo"}), service("all", {})]
    lines = c.function_records(pods, services, [claim("sf-305", A), claim("sf-306", B)])
    assert lines == [f"function=jet2,305,{A},server,echo", f"function=jet2,306,{B},client,-"], lines

    # A Service is named only when certain: the annotation picks among selectors.
    two = services + [service("echo-admin", {"app": "echo"})]
    assert c.function_records(pods, two, [claim("sf-305", A)]) == [
        f"function=jet2,305,{A},server,-"
    ]
    annotated = [pod(A, "server", {"app": "echo"}, {c.SERVICE_ANNOTATION: "echo-admin"})]
    assert c.function_records(annotated, two, [claim("sf-305", A)]) == [
        f"function=jet2,305,{A},server,echo-admin"
    ]
    unrelated = [pod(A, "server", {"app": "echo"}, {c.SERVICE_ANNOTATION: "other"})]
    assert c.function_records(unrelated, two, [claim("sf-305", A)]) == [
        f"function=jet2,305,{A},server,-"
    ]

    # No binding: a shared claim, an unreserved one, another driver, an ended Pod,
    # a device that is not sf-<vhca>, one function allocated twice.
    assert c.function_records(pods, services, [claim("sf-305", A, B)]) == []
    assert c.function_records(pods, services, [claim("sf-305")]) == []
    assert c.function_records(pods, services, [claim("sf-305", A, driver="gpu.example.com")]) == []
    assert (
        c.function_records([pod(A, "server", phase="Failed")], services, [claim("sf-305", A)]) == []
    )
    assert c.function_records(pods, services, [claim("gpu0", A)]) == []
    assert c.function_records(pods, services, [claim("sf-70000", A)]) == []
    assert c.function_records(pods, services, [claim("sf-305", A), claim("sf-305", B)]) == []

    # The records ride in the signed generation after every other kind.
    body = c.build_body(1, [], pods, services, [], [], claims=[claim("sf-305", A)])
    assert body.splitlines()[-1] == f"function=jet2,305,{A},server,echo", body
    print("controller function records: binding, Service choice, refusals, placement in body: PASS")


if __name__ == "__main__":
    main()
