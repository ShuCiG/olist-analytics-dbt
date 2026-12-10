"""Mask personal email addresses in text for a public page (stdin -> stdout, #482).

The drift job writes the terraform plan to its job summary, which anyone can read on a
public repository. A binding added in the console (`user:someone@gmail.com`) or a
notification address would show in clear text. Every address except a service
account's (`...iam.gserviceaccount.com`, not personal and needed to read the plan)
becomes its first letter + `***` + its domain, as in iam_drift.mask.

Usage: terraform show -no-color plan | python3 .github/scripts/mask_emails.py
"""

from __future__ import annotations

import re
import sys

EMAIL = re.compile(r"([A-Za-z0-9._%+-])[A-Za-z0-9._%+-]*@([A-Za-z0-9.-]+\.[A-Za-z]{2,})")


def mask(text: str) -> str:
    def repl(m: re.Match[str]) -> str:
        if m[2].endswith("gserviceaccount.com"):
            return m[0]
        return f"{m[1]}***@{m[2]}"

    return EMAIL.sub(repl, text)


if __name__ == "__main__":
    sys.stdout.write(mask(sys.stdin.read()))
