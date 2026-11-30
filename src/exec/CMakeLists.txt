target_sources(
  sirius_objects
  PRIVATE arrow_result_stream.cpp batch_stream.cpp stream_session.cpp
          stream_bind_catalog.cpp stream_plan_bindings.cpp
          streaming_fragment.cpp
          seekdb_connector/context.cpp
          seekdb_connector/owner_api.cpp
          seekdb_connector/owner_plan.cpp
          seekdb_connector/source_factory.cpp)
