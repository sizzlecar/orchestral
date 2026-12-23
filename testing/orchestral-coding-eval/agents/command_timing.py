"""Bounded next-action check of foreground timing and explicit input constraints."""

import argparse
import hashlib
import json
from pathlib import Path

import launch_choice
import poll_choice as probe
import process_choice as cases
from exercises import sha
from verification_choice import SYSTEM

GUIDANCE = "Honor explicit command timing. Otherwise wait for foreground commands in the initial call (yield_time_ms=60000, returns on exit). Use short waits for background or interactive work. Keep stdin closed unless input is needed."
ARMS = ("base", "candidate")


def capture(directory, config):
    schemas = {}
    for arm in ARMS:
        settings = directory / (arm + ".json")
        digest = SYSTEM
        if arm == "candidate":
            _, system = schemas["base"]
            start = "Inspect before editing."
            if system.count(start) != 1:
                raise ValueError("baseline prompt changed")
            updated = system.replace(start, GUIDANCE + " " + start)
            digest = hashlib.sha256(updated.encode()).hexdigest()
        schemas[arm] = probe.schemas(settings, config, system_digest=digest)
    if schemas["base"][0] != schemas["candidate"][0]:
        raise ValueError("tool definitions changed")
    return schemas


def main():
    args = probe.arguments(argparse.ArgumentParser(description=__doc__))
    schemas = capture(args.settings, args.config)
    prompts = {
        (case[0], arm): cases.request(case, "native", *schemas[arm])
        for case in cases.CASES
        for arm in ARMS
    }
    plan = {
        "scope": "Development only. Same native schema, changed system guidance only. No command dispatch.",
        "change": GUIDANCE,
        "primary": "Four foreground commands after a short wait >=16/20 and gain >=4. Additional default-history foreground >=9/10 with no regression.",
        "guards": "TTY, closed-input background with a specified delay, and explicit open pipe each >=9/10 and no regression. Keep all failures. No release or whole-task verdict.",
        "model": probe.MODEL,
        "effort": "medium",
        "output": probe.OUTPUT,
        "usd_cap": probe.CAP,
        "order": probe.schedule(cases.CASES, ARMS),
        "clients": {
            k: json.loads((args.settings / (k + ".json")).read_text())["identities"][
                "orch"
            ]["sha256"]
            for k in ARMS
        },
        "sources": {
            p.name: sha(p)
            for p in map(
                Path, (__file__, probe.__file__, cases.__file__, launch_choice.__file__)
            )
        },
        "inputs": {
            k + "-" + a: hashlib.sha256(probe.wire(v)).hexdigest()
            for (k, a), v in prompts.items()
        },
    }
    probe.execute(
        args, plan, prompts, lambda data: cases.classify(data, "native"), "observation"
    )


if __name__ == "__main__":
    main()
