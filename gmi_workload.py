"""Run a paired, exact-answer benchmark through GMI Cloud and Flagsmith."""

from collections import Counter, defaultdict
from statistics import mean
from time import perf_counter

from openai import APIConnectionError, APIStatusError, OpenAI

BASE_URL = "https://api.gmi-serving.com/v1"
LATENCY = "gmi_inference_latency_ms"
CORRECT = "gmi_answer_correct"
DEFAULT_MODELS = {
    "control": "google/gemma-4-26b-a4b-it",
    "treatment": "Qwen/Qwen3.8-Flash",
}


class GmiUnavailable(RuntimeError):
    """The provider could not complete the live benchmark."""


CASES = (
    (
        "A customer bought 4 books for 725 cents each and paid 450 cents for shipping. What is the total in cents?",
        3350,
    ),
    (
        "The invoice contains 3 items at 1900 cents each, a 600-cent discount, and a 300-cent delivery fee. What is the final total in cents?",
        5400,
    ),
    (
        "From a 12000-cent purchase, the seller refunded two charges of 1700 cents each. What remains charged in cents?",
        8600,
    ),
    (
        "A 4800-cent payment was split evenly among six people. One person paid a 75-cent service fee. What did that person pay in cents?",
        875,
    ),
    (
        "A bill has lines of 1500, 2200, and 3900 cents. The middle line is void. Sales tax is 5 percent on the remaining total. What is the final bill in cents?",
        5670,
    ),
    (
        "A 10-pack costs 3450 cents. You buy three packs and return one full pack. A fixed 225-cent handling fee is added once. What is the final total in cents?",
        7125,
    ),
)


def experiment_identities(flagsmith, feature, per_arm, prefix):
    assigned = defaultdict(list)
    for number in range(128):
        identity = f"{prefix}-{number}"
        flag = flagsmith.get_identity_flags(identity).get_flag(feature)
        if (
            flag.experiment
            and flag.experiment.in_experiment
            and flag.variant in DEFAULT_MODELS
            and len(assigned[flag.variant]) < per_arm
        ):
            assigned[flag.variant].append(identity)
        if sum(map(len, assigned.values())) == 2 * per_arm:
            return assigned
    raise RuntimeError(
        "Flagsmith did not allocate enough identities to both benchmark arms"
    )


def benchmark(flagsmith, feature, api_key, models, *, client_factory=OpenAI):
    identities = experiment_identities(flagsmith, feature, len(CASES), "gmi")
    outcomes = {arm: [] for arm in models}
    with client_factory(
        api_key=api_key, base_url=BASE_URL, timeout=35, max_retries=0
    ) as client:
        try:
            available = {model.id for model in client.models.list().data}
        except APIStatusError as exc:
            raise GmiUnavailable(
                f"GMI model catalog returned HTTP {exc.status_code}"
            ) from None
        except APIConnectionError:
            raise GmiUnavailable("Could not reach the GMI model catalog") from None
        if set(models.values()) - available:
            raise GmiUnavailable("A benchmark model is unavailable on this GMI API key")
        for index, (prompt, expected) in enumerate(CASES):
            # Alternate model order while sending every case to each arm.
            order = (
                ("control", "treatment") if index % 2 == 0 else ("treatment", "control")
            )
            for arm in order:
                identity = identities[arm][index]
                flag = flagsmith.get_experiment_flag(feature, identifier=identity)
                if flag.variant != arm or not (
                    flag.experiment and flag.experiment.in_experiment
                ):
                    raise RuntimeError(
                        "Flagsmith assignment changed during the benchmark"
                    )
                started = perf_counter()
                try:
                    response = client.chat.completions.create(
                        model=models[arm],
                        messages=[
                            {
                                "role": "user",
                                "content": f"{prompt} Return only the integer, without commas or explanation.",
                            }
                        ],
                        temperature=0,
                        max_tokens=128,
                    )
                except APIConnectionError:
                    outcomes[arm].append({"case": index + 1, "failure": "connection"})
                    continue
                except APIStatusError as exc:
                    if exc.status_code in {401, 402, 403, 404, 429}:
                        raise GmiUnavailable(
                            f"GMI benchmark stopped at HTTP {exc.status_code}"
                        ) from None
                    outcomes[arm].append(
                        {"case": index + 1, "failure": f"HTTP {exc.status_code}"}
                    )
                    continue
                elapsed = round((perf_counter() - started) * 1000, 3)
                content = (
                    response.choices[0].message.content if response.choices else None
                )
                correct = (content or "").strip() == str(expected)
                flagsmith.track_event(LATENCY, identifier=identity, value=elapsed)
                if correct:
                    flagsmith.track_event(CORRECT, identifier=identity, value=1)
                outcomes[arm].append(
                    {
                        "case": index + 1,
                        "latency_ms": elapsed,
                        "correct": correct,
                        "prompt_tokens": response.usage.prompt_tokens
                        if response.usage
                        else None,
                        "completion_tokens": response.usage.completion_tokens
                        if response.usage
                        else None,
                    }
                )

    summary = {}
    for arm, trials in outcomes.items():
        latencies = [trial["latency_ms"] for trial in trials if "latency_ms" in trial]
        if len(latencies) != len(CASES):
            failures = Counter(
                trial["failure"] for trial in trials if "failure" in trial
            )
            details = ", ".join(
                f"{label}: {count}" for label, count in sorted(failures.items())
            )
            raise GmiUnavailable(
                f"GMI completed {len(latencies)}/{len(CASES)} requests in {arm} ({details})"
            )
        summary[arm] = {
            "model": models[arm],
            "requests": len(trials),
            "correct": sum(trial.get("correct", False) for trial in trials),
            "mean_latency_ms": mean(latencies),
            "trials": trials,
        }
    flagsmith.flush_events()
    return {
        "provider": "GMI Cloud Inference",
        "task": "Exact-answer billing arithmetic on six synthetic prompts per arm",
        "purpose": "Verify telemetry migration on real inference calls",
        "arms": summary,
    }
