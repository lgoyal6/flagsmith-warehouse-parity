import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock

from gmi_workload import CASES, CORRECT, DEFAULT_MODELS, LATENCY, benchmark


class GmiBenchmarkTests(unittest.TestCase):
    def test_paired_models_emit_latency_and_only_correct_conversions(self):
        sdk = MagicMock()

        def assignment(identity):
            arm = "control" if int(identity.rsplit("-", 1)[1]) % 2 == 0 else "treatment"
            return SimpleNamespace(
                variant=arm, experiment=SimpleNamespace(in_experiment=True)
            )

        sdk.get_identity_flags.side_effect = lambda identity: SimpleNamespace(
            get_flag=lambda feature: assignment(identity)
        )
        sdk.get_experiment_flag.side_effect = lambda feature, identifier: assignment(
            identifier
        )
        factory = MagicMock()
        client = factory.return_value.__enter__.return_value
        client.models.list.return_value = SimpleNamespace(
            data=[SimpleNamespace(id=model) for model in DEFAULT_MODELS.values()]
        )

        def complete(*, model, messages, **kwargs):
            prompt = messages[0]["content"]
            expected = next(answer for text, answer in CASES if prompt.startswith(text))
            assert kwargs["max_tokens"] == 128
            content = str(expected) if model == DEFAULT_MODELS["control"] else "wrong"
            return SimpleNamespace(
                choices=[SimpleNamespace(message=SimpleNamespace(content=content))],
                usage=SimpleNamespace(prompt_tokens=10, completion_tokens=2),
            )

        client.chat.completions.create.side_effect = complete
        report = benchmark(
            sdk, "gmi-test", "unit-test", DEFAULT_MODELS, client_factory=factory
        )
        self.assertEqual(report["arms"]["control"]["correct"], len(CASES))
        self.assertEqual(report["arms"]["treatment"]["correct"], 0)
        events = [call.args[0] for call in sdk.track_event.call_args_list]
        self.assertEqual(events.count(LATENCY), 2 * len(CASES))
        self.assertEqual(events.count(CORRECT), len(CASES))
        self.assertEqual(sdk.get_experiment_flag.call_count, 2 * len(CASES))
        sdk.flush_events.assert_called_once()


if __name__ == "__main__":
    unittest.main()
