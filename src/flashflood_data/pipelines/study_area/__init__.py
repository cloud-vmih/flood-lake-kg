"""Build canonical L12 study-area geometries before ingestion DAGs run."""

__all__ = ["StudyAreaBuildResult", "StudyAreaPipeline", "build_study_area_pipeline"]


def __getattr__(name: str):
    # Diagnostics is also consumed by static acquisition; avoid eagerly importing
    # that pipeline while importing its AOI preflight dependency.
    if name in __all__:
        from flashflood_data.pipelines.study_area import pipeline

        return getattr(pipeline, name)
    raise AttributeError(name)
