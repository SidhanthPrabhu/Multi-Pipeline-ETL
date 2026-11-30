"""Pipeline registry. Add a pipeline by subclassing BasePipeline and either
editing REGISTRY or adding `plugins: {name: "module:Class"}` to config/default.yaml."""
import importlib

REGISTRY = {
    "hive": "nasa_etl.pipelines.hive_pipeline:HivePipeline",
    "mongo": "nasa_etl.pipelines.mongo_pipeline:MongoPipeline",
    "pig": "nasa_etl.pipelines.pig_pipeline:PigPipeline",
    "mapreduce": "nasa_etl.pipelines.mapreduce_pipeline:MapReducePipeline",
}
# Config sections owned by the built-in engines. load_config() skips every one
# that was not requested, so an unset ${PIG_HOME} never breaks a tool that only
# needs PostgreSQL.
ENGINE_SECTIONS = ("hive", "mongo", "pig", "mapreduce")


def pipeline_target(name, cfg):
    table = {**REGISTRY, **(cfg.get("plugins") or {})}
    if name not in table:
        raise SystemExit(f"Unknown pipeline '{name}'. Available: {', '.join(sorted(table))}")
    return table[name]


def get_pipeline(name, cfg):
    module, cls = pipeline_target(name, cfg).split(":")
    return getattr(importlib.import_module(module), cls)(cfg)
