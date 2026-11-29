# Included after osr-ffi's deferred native CMake hook. Reuse its patched OSR
# checkout, dependency graph, compiler, and the exact native routing library.
if(NOT TARGET osr OR NOT TARGET catenary_osr_bridge)
  message(FATAL_ERROR "ASTER requires a configured osr-ffi native build")
endif()
if(NOT ASTER_NATIVE_SOURCE_DIR OR NOT ASTER_OSR_REVISION)
  message(FATAL_ERROR "Missing ASTER native build settings")
endif()
add_executable(aster-osr-export "${ASTER_NATIVE_SOURCE_DIR}/osr-export.cc")
target_compile_features(aster-osr-export PRIVATE cxx_std_23)
target_compile_definitions(aster-osr-export PRIVATE
  ASTER_OSR_REVISION="${ASTER_OSR_REVISION}")
target_link_libraries(aster-osr-export PRIVATE osr TBB::tbb)
set_target_properties(aster-osr-export PROPERTIES COMPILE_WARNING_AS_ERROR OFF)
