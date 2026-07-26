#!/usr/bin/env python3
"""Guard the explicit feature matrix that replaces `--all-features`.

`--all-features` stops being usable once two mutually exclusive backends
exist (docs/PLAN_BACKEND_TRAIT.md §3-E), so CI names its feature sets
explicitly. A hand-written list has one dangerous failure mode: under
*implicit* target selection — `--all-targets`, or a bare `cargo build` —
cargo skips a target whose `required-features` are not met, says nothing,
and exits 0. (Naming a target explicitly, `cargo test --test foo`, is
safe: cargo hard-errors there. So the hazard is exactly the clippy steps.)

This script makes that failure loud. Run it with the same feature lists CI
passes to cargo:

    python scripts/check-feature-coverage.py \
        --package mqtt-typed-client \
        --features "$FULL_FEATURES" \
        --msrv-features "$MSRV_FEATURES" \
        --forwards-to mqtt-typed-client-core="$CORE_FEATURES"

It asserts, against `cargo metadata`:

1. every named feature actually exists in the package;
2. each feature set covers every target's `required-features`;
3. the MSRV set is a subset of the full set;
4. the full set matches the crate's docs.rs feature list, so what we
   document is what we test;
5. with `--forwards-to`, that the package's passthrough features reach
   exactly the feature set the other crate is itself checked against —
   two hand-written lists that must stay equivalent, and nothing else
   relates them.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys


def load_package(name: str) -> dict:
	meta = json.loads(
		subprocess.run(
			["cargo", "metadata", "--no-deps", "--format-version", "1"],
			check=True,
			capture_output=True,
			text=True,
		).stdout
	)
	for package in meta["packages"]:
		if package["name"] == name:
			return package
	sys.exit(f"error: package `{name}` is not a member of this workspace")


def parse_list(raw: str) -> list[str]:
	return [item for item in raw.replace(",", " ").split() if item]


def resolve(
	package: dict, selected: list[str], with_default: bool = True
) -> set[str]:
	"""Transitively expand a feature selection within one package.

	Only bare names are followed: `dep:foo` and `other-crate/foo` entries
	cannot satisfy a `required-features` clause, which names features of
	this package alone.
	"""
	table = package["features"]
	pending = ["default", *selected] if with_default else list(selected)
	resolved: set[str] = set()
	while pending:
		feature = pending.pop()
		if feature in resolved or feature not in table:
			continue
		resolved.add(feature)
		pending.extend(
			entry
			for entry in table[feature]
			if "/" not in entry and not entry.startswith("dep:")
		)
	return resolved


def check_names(package: dict, label: str, selected: list[str]) -> list[str]:
	unknown = [name for name in selected if name not in package["features"]]
	if not unknown:
		return []
	return [f"{label}: no such feature(s): {', '.join(sorted(unknown))}"]


def check_coverage(
	package: dict, label: str, selected: list[str], with_default: bool = True
) -> list[str]:
	enabled = resolve(package, selected, with_default)
	problems = []
	for target in package["targets"]:
		required = set(target.get("required-features") or [])
		missing = required - enabled
		if missing:
			problems.append(
				f"{label}: target `{target['name']}` would be SILENTLY SKIPPED "
				f"- missing {', '.join(sorted(missing))}"
			)
	return problems


def check_docs_rs(
	package: dict, selected: list[str], with_default: bool
) -> list[str]:
	docs_rs = (package.get("metadata") or {}).get("docs", {}).get("rs", {})
	if docs_rs.get("all-features"):
		return [
			"docs.rs still declares `all-features = true`; it must name an "
			"explicit feature list, for the same reason CI does"
		]
	# Otherwise the comparison below is between sets resolved under
	# different starting conditions, and says nothing.
	if bool(docs_rs.get("no-default-features")) != (not with_default):
		return [
			"docs.rs `no-default-features` disagrees with how CI builds this "
			"package; the two must match or the feature-list comparison is "
			"meaningless"
		]
	documented = set(docs_rs.get("features") or [])
	tested = set(selected)
	problems = []
	if documented - tested:
		problems.append(
			"documented on docs.rs but not in the CI feature set: "
			+ ", ".join(sorted(documented - tested))
		)
	if tested - documented:
		problems.append(
			"in the CI feature set but not documented on docs.rs: "
			+ ", ".join(sorted(tested - documented))
		)
	return problems


def check_forwarding(
	package: dict,
	selected: list[str],
	with_default: bool,
	dependency: str,
	expected: list[str],
) -> list[str]:
	"""Assert a passthrough crate reaches exactly the dependency's own set.

	`FULL_FEATURES` and `CORE_FEATURES` are two hand-written lists whose
	equivalence is the whole point of the passthrough features, and which
	nothing else in the build relates to each other.
	"""
	table = package["features"]
	forwarded = {
		entry.split("/", 1)[1]
		for feature in resolve(package, selected, with_default)
		for entry in table.get(feature, [])
		if entry.split("?", 1)[0].split("/", 1)[0] == dependency and "/" in entry
	}
	wanted = set(expected)
	problems = []
	if wanted - forwarded:
		problems.append(
			f"checked against `{dependency}` but no passthrough feature "
			f"reaches: {', '.join(sorted(wanted - forwarded))}"
		)
	if forwarded - wanted:
		problems.append(
			f"forwards to `{dependency}` features that are not in its own "
			f"checked set: {', '.join(sorted(forwarded - wanted))}"
		)
	return problems


def main() -> int:
	parser = argparse.ArgumentParser(description=__doc__)
	parser.add_argument("-p", "--package", required=True)
	parser.add_argument("--features", required=True)
	parser.add_argument("--msrv-features", default=None)
	parser.add_argument(
		"--no-default-features",
		action="store_true",
		help="model a cargo invocation that turns defaults off",
	)
	parser.add_argument(
		"--forwards-to",
		metavar="DEP=FEATURES",
		default=None,
		help="assert the passthrough features reach exactly this set",
	)
	args = parser.parse_args()

	package = load_package(args.package)
	full = parse_list(args.features)
	with_default = not args.no_default_features

	problems = check_names(package, "full", full)
	problems += check_coverage(package, "full", full, with_default)
	problems += check_docs_rs(package, full, with_default)

	if args.forwards_to is not None:
		dependency, _, expected = args.forwards_to.partition("=")
		problems += check_forwarding(
			package, full, with_default, dependency, parse_list(expected)
		)

	if args.msrv_features is not None:
		msrv = parse_list(args.msrv_features)
		problems += check_names(package, "msrv", msrv)
		problems += check_coverage(package, "msrv", msrv, with_default)
		extra = set(msrv) - set(full)
		if extra:
			problems.append(
				"msrv: enables features the full set does not: "
				+ ", ".join(sorted(extra))
			)

	if problems:
		print(f"feature matrix check FAILED for `{args.package}`:")
		for problem in problems:
			print(f"  - {problem}")
		return 1

	print(f"feature matrix check OK for `{args.package}`")
	return 0


if __name__ == "__main__":
	sys.exit(main())
