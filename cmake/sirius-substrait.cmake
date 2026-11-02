# Compile the DuckDB substrait extension's Substrait->DuckDB reader directly
# into the sirius target so the FFI (src/sirius_ffi.cpp) can call
# `duckdb::SubstraitToDuckDB`. Only the from-substrait direction plus its
# bundled protobuf (renamespaced to `duckdb::google::protobuf`, no abseil) are
# compiled in — NOT the substrait SQL functions, to_substrait, or a second
# loadable extension — so there is no symbol collision with conda/system
# protobuf or a duplicate extension.
set(SIRIUS_SUBSTRAIT_DIR "${CMAKE_CURRENT_SOURCE_DIR}/substrait")
# The pinned reader omits anti-join cases and expression-form fetch bounds.
# Apply the small compatibility patch to a build-tree copy, leaving the upstream
# submodule clean and the build reproducible.
set(_substrait_reader
    "${CMAKE_CURRENT_BINARY_DIR}/substrait/from_substrait.cpp")
set(_substrait_patch
    "${CMAKE_CURRENT_SOURCE_DIR}/patches/substrait-host-compat.patch")
set_property(
  DIRECTORY
  APPEND
  PROPERTY CMAKE_CONFIGURE_DEPENDS
           "${SIRIUS_SUBSTRAIT_DIR}/src/from_substrait.cpp"
           "${_substrait_patch}")
configure_file("${SIRIUS_SUBSTRAIT_DIR}/src/from_substrait.cpp"
               "${_substrait_reader}" COPYONLY)
find_program(SIRIUS_PATCH_EXECUTABLE patch REQUIRED)
execute_process(
  COMMAND "${SIRIUS_PATCH_EXECUTABLE}" --batch --forward "${_substrait_reader}"
          "${_substrait_patch}"
  RESULT_VARIABLE _substrait_patch_status
  OUTPUT_QUIET)
if(NOT _substrait_patch_status EQUAL 0)
  message(FATAL_ERROR "Pinned Substrait host compatibility patch failed")
endif()
file(GLOB_RECURSE SIRIUS_SUBSTRAIT_PROTOBUF_SOURCES
     "${SIRIUS_SUBSTRAIT_DIR}/third_party/google/protobuf/*.cc")
set(SIRIUS_SUBSTRAIT_SOURCES
    ${_substrait_reader}
    ${SIRIUS_SUBSTRAIT_DIR}/src/custom_extensions.cpp
    ${SIRIUS_SUBSTRAIT_DIR}/src/custom_extensions_generated.cpp
    ${SIRIUS_SUBSTRAIT_DIR}/third_party/substrait/substrait/algebra.pb.cc
    ${SIRIUS_SUBSTRAIT_DIR}/third_party/substrait/substrait/extended_expression.pb.cc
    ${SIRIUS_SUBSTRAIT_DIR}/third_party/substrait/substrait/plan.pb.cc
    ${SIRIUS_SUBSTRAIT_DIR}/third_party/substrait/substrait/type.pb.cc
    ${SIRIUS_SUBSTRAIT_DIR}/third_party/substrait/substrait/extensions/extensions.pb.cc
    ${SIRIUS_SUBSTRAIT_PROTOBUF_SOURCES})
# The vendored/generated protobuf + substrait TUs are not warning-clean; never
# fail the build on them.
set_source_files_properties(${SIRIUS_SUBSTRAIT_SOURCES}
                            PROPERTIES COMPILE_OPTIONS "-w")
target_sources(sirius_objects PRIVATE ${SIRIUS_SUBSTRAIT_SOURCES})
