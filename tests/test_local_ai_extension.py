import json
import os
import tempfile
import unittest
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from mapmover.runtime.local_ai_extension import LocalAIUnavailable, load_extension, run_explore_chat
from mapmover.runtime.chat_shared import build_provider_error_payload
from tools.ai.build_candidate import build_candidate
from tools.ai.secrets import delete_key, get_key, set_key, status


SOURCE = Path(__file__).resolve().parents[1] / "tools" / "ai"


class LocalAIExtensionTests(unittest.TestCase):
    def test_candidate_uses_unified_software_layout_and_loads(self):
        with tempfile.TemporaryDirectory(prefix="daedalmap-ai-test-") as temporary:
            root = Path(temporary)
            result = build_candidate(root, "0.1.0-test", source_dir=SOURCE)
            artifact = Path(result["artifact"])
            self.assertIn("downloadable/software/daedalmap-ai/stable/0.1.0-test", artifact.as_posix())
            with zipfile.ZipFile(artifact) as archive:
                self.assertIn("ai/extension.json", archive.namelist())
                self.assertIn("ai/transport.py", archive.namelist())
                self.assertIn("requirements.txt", archive.namelist())
                archive.extractall(root / "installed")
            installed = load_extension(root / "installed")
            self.assertEqual(installed.status(root)["mapping_interface"], 1)
            fake_client = SimpleNamespace(messages=SimpleNamespace(create=lambda **_:
                SimpleNamespace(stop_reason="end_turn", content=[SimpleNamespace(text="Installed transport ready")])))
            with patch.object(installed, "build_client", return_value=fake_client):
                answer = installed.run_explore_chat(
                    selection=SimpleNamespace(provider="anthropic", model="claude-haiku-4-5", temperature=0),
                    state_dir=root, system_prompt="Test", messages=[], tool_definitions=[],
                    on_tool_call=lambda *_: "",
                )
            self.assertEqual(answer, "Installed transport ready")
            release = json.loads(Path(result["manifest"]).read_text(encoding="utf-8"))
            self.assertEqual(release["artifact"]["sha256"], result["sha256"])
            with self.assertRaises(FileExistsError):
                build_candidate(root, "0.1.0-test", source_dir=SOURCE)

    def test_incompatible_extension_is_rejected(self):
        with tempfile.TemporaryDirectory(prefix="daedalmap-ai-test-") as temporary:
            root = Path(temporary)
            package = root / "ai"
            package.mkdir()
            (package / "extension.json").write_text('{"product":"daedalmap-ai","mapping_interface":2}', encoding="utf-8")
            (package / "provider.py").write_text("", encoding="utf-8")
            with self.assertRaises(LocalAIUnavailable):
                load_extension(root)

    def test_local_chat_requires_extension_and_reports_setup_action(self):
        with patch.dict(os.environ, {"DAEDALMAP_ACCESS_MODE": "local_wrapper"}):
            with patch("mapmover.runtime.local_ai_extension.load_extension",
                       side_effect=LocalAIUnavailable("Local AI is not installed")):
                with self.assertRaises(LocalAIUnavailable) as raised:
                    run_explore_chat(selection=SimpleNamespace(provider="anthropic"))
        payload = build_provider_error_payload(raised.exception, lane="explore")
        self.assertEqual(payload["error_code"], "local_ai_unavailable")
        self.assertIn("Install", payload["retry_hint"])

    @unittest.skipUnless(os.name == "nt", "Windows DPAPI key store")
    def test_key_store_is_encrypted_and_removable(self):
        with tempfile.TemporaryDirectory(prefix="daedalmap-ai-test-") as temporary:
            root = Path(temporary)
            set_key(root, "anthropic", "test-secret-for-dpapi")
            ciphertext = (root / "ai" / "provider_keys.dpapi").read_bytes()
            self.assertNotIn(b"test-secret-for-dpapi", ciphertext)
            self.assertEqual(get_key(root, "anthropic"), "test-secret-for-dpapi")
            self.assertEqual(status(root), {"anthropic": True})
            delete_key(root, "anthropic")
            self.assertEqual(status(root), {"anthropic": False})
            self.assertFalse((root / "ai" / "provider_keys.dpapi").exists())

    @unittest.skipUnless(os.name == "nt", "Windows DPAPI key store")
    def test_installed_adapter_reads_protected_key_for_model_client(self):
        with tempfile.TemporaryDirectory(prefix="daedalmap-ai-test-") as temporary:
            state_dir = Path(temporary)
            selection = SimpleNamespace(provider="anthropic", model="claude-haiku-4-5", temperature=0)
            with (patch.dict(os.environ, {"DAEDALMAP_AI_EXTENSION_ROOT": str(SOURCE.parent),
                                       "DAEDALMAP_ACCESS_MODE": "local_wrapper"}),
                  patch("mapmover.paths.STATE_DIR", state_dir)):
                with self.assertRaises(LocalAIUnavailable):
                    run_explore_chat(selection=selection, system_prompt="Test", messages=[],
                                     tool_definitions=[], on_tool_call=lambda *_: "")
                set_key(state_dir, "anthropic", "test-adapter-key")
                with patch("anthropic.Anthropic") as client_factory:
                    client_factory.return_value.messages.create.return_value = SimpleNamespace(
                        stop_reason="end_turn", content=[SimpleNamespace(text="Ready")],
                    )
                    answer = run_explore_chat(selection=selection, system_prompt="Test", messages=[],
                                              tool_definitions=[], on_tool_call=lambda *_: "")
                self.assertEqual(answer, "Ready")
                client_factory.assert_called_once_with(api_key="test-adapter-key")


if __name__ == "__main__":
    unittest.main()
