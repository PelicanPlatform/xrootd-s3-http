# Checks that a built plugin library carries the feature string from
# src/Features.hh, which programs read from the file without loading it.
#
# Usage: cmake -DLIBRARY=<path> -DFEATURE=<name> -P check_features.cmake

cmake_minimum_required(VERSION 3.14)

file(STRINGS "${LIBRARY}" markers REGEX "^XrdS3HttpFeatures:")
list(LENGTH markers count)
if(NOT count EQUAL 1)
  message(FATAL_ERROR "${LIBRARY}: expected one feature string, found ${count}: ${markers}")
endif()

string(REPLACE "XrdS3HttpFeatures:" "" features "${markers}")
string(REPLACE "," ";" features "${features}")
if(NOT FEATURE IN_LIST features)
  message(FATAL_ERROR "${LIBRARY}: feature ${FEATURE} missing from ${markers}")
endif()
