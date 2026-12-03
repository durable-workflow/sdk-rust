#!/usr/bin/env python3
"""Compile the Laravel README in a fresh app and run the documented worker help."""

import os
from pathlib import Path
import re
import shlex
import subprocess
import tempfile


ROOT = Path(__file__).resolve().parents[2]
LARAVEL = ROOT / "integrations" / "laravel"


def code_block(readme: str, section: str, language: str) -> str:
    chapter = re.search(rf"^#{{2,3}} {re.escape(section)}\n(.*?)(?=^#{{2,3}} |\Z)", readme, re.M | re.S)
    if chapter is not None:
        block = re.search(rf"^```{language}\n(.*?)^```$", chapter[1], re.M | re.S)
        if block is not None:
            return block[1]
    raise ValueError(f"missing {language} example in {section}")


def run(command: list[str], app: Path, **kwargs) -> subprocess.CompletedProcess:
    return subprocess.run(command, cwd=app, check=True, text=True, **kwargs)


def main() -> None:
    readme = (LARAVEL / "README.md").read_text(encoding="utf-8")
    with tempfile.TemporaryDirectory(prefix="sdk-rust-laravel-readme-") as tmp:
        app = Path(tmp)
        run(
            ["cargo", "init", "--name", "onboarding-smoke", "--edition", "2024", "--bin", "--vcs", "none"],
            app,
        )
        with (app / "Cargo.toml").open("a", encoding="utf-8") as manifest:
            manifest.write('\n[lib]\nname = "app"\n')
        (app / "src/lib.rs").write_text(
            "mod app;\n"
            "mod demo;\n"
            "pub use app::configure;\n"
            "use laravel::console::{Console, command};\n"
            '#[command("onboarding:verify")]\n'
            "async fn verify(console: &mut Console) -> laravel::Result<()> {\n"
            '    console.line("Discovered an app library command.");\n'
            "    Ok(())\n"
            "}\n"
            "pub mod testing {\n"
            "    pub fn create() -> laravel::Application {\n"
            "        laravel::Application::configure().create()\n"
            "    }\n"
            "}\n",
            encoding="utf-8",
        )
        install = code_block(readme, "Install", "sh").split()
        if install != ["cargo", "add", "durable-workflow-laravel"]:
            raise ValueError("the integration is the only Durable Workflow dependency")
        run(["cargo", "add", "--path", str(LARAVEL)], app)
        for line in code_block(readme, "App dependencies", "sh").splitlines():
            command = shlex.split(line)
            if command[:2] != ["cargo", "add"] or command[2] == "durable-workflow":
                raise ValueError(f"expected a cargo add command in the install example: {line}")
            run(command, app)

        (app / "src/app.rs").write_text(
            "use laravel::Application;\n"
            + code_block(readme, "Register the provider", "rust")
            + "\npub fn configure() -> laravel::foundation::ApplicationBuilder {\n"
            + code_block(readme, "Add the provider", "rust")
            + ".with_routing(|routing, _| { routing.api(crate::demo::routes); })\n}\n",
            encoding="utf-8",
        )
        (app / "src/demo.rs").write_text(
            "use laravel::prelude::*;\n"
            + code_block(readme, "Local development", "rust")
            + '\npub fn routes(route: &mut Router) {\n'
            '    route.post("/durable-demo/{order_id}", checkout);\n}\n',
            encoding="utf-8",
        )

        source = "fn main() -> std::process::ExitCode { app::configure().run() }\n"
        config = code_block(readme, "Configure", "rust").rstrip().removesuffix(";")
        source += (
            "\n#[allow(dead_code)]\nfn configure_queue() -> laravel::foundation::ApplicationBuilder {\n"
            "use durable_workflow_laravel::DurableWorkflowConfig;\n"
            + config + "\n}\n"
        )
        for module, chapter in [
            ("orders", "Start and interact with workflows"),
            ("links", "Send a signal from a link"),
        ]:
            example = code_block(readme, chapter, "rust")
            source += f"\n#[allow(dead_code)]\nmod {module} {{\n{example}\n}}\n"
        fake = code_block(readme, "Test with the fake", "rust")
        source += f"\n#[cfg(test)]\nmod tests {{\n{fake}\n}}\n"
        (app / "src/main.rs").write_text(source, encoding="utf-8")
        # Share the dependency build with the existing Laravel tests in CI.
        os.environ.setdefault("CARGO_TARGET_DIR", str(LARAVEL / "target"))
        run(["cargo", "check", "--locked", "--tests"], app)
        worker = shlex.split(code_block(readme, "Run a worker", "sh").splitlines()[0])
        output = run([*worker, "--help"], app, stdout=subprocess.PIPE).stdout
        if "durable-workflow:work" not in output or "--poll-timeout" not in output:
            raise AssertionError(f"worker help did not list its options:\n{output}")
        output = run(
            ["cargo", "run", "--locked", "--", "onboarding:verify"],
            app,
            stdout=subprocess.PIPE,
        ).stdout
        if "Discovered an app library command." not in output:
            raise AssertionError(f"Laravel did not discover the app library command:\n{output}")


if __name__ == "__main__":
    main()
