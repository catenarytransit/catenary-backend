cmake_minimum_required(VERSION 3.20)
project(aster_ifc LANGUAGES CXX)
find_package(TBB CONFIG REQUIRED COMPONENTS tbb)
if(NOT IFC_SOURCE_DIR OR NOT ASTER_IFC_REVISION)
  message(FATAL_ERROR "Pass pinned IFC_SOURCE_DIR and ASTER_IFC_REVISION")
endif()
add_executable(aster-ifc-order
  ifc-order.cc
  "${IFC_SOURCE_DIR}/src/permutation.cpp"
  "${IFC_SOURCE_DIR}/src/geo_pos.cpp"
  "${IFC_SOURCE_DIR}/src/file_utility.cpp")
target_include_directories(aster-ifc-order SYSTEM PRIVATE "${IFC_SOURCE_DIR}/src")
target_compile_features(aster-ifc-order PRIVATE cxx_std_20)
target_compile_definitions(aster-ifc-order PRIVATE
  ASTER_IFC_REVISION="${ASTER_IFC_REVISION}")
target_link_libraries(aster-ifc-order PRIVATE TBB::tbb)
