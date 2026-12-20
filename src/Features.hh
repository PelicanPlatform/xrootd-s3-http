/***************************************************************
 *
 * Copyright (C) 2026, Pelican Project, Morgridge Institute for Research
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you
 * may not use this file except in compliance with the License.  You may
 * obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 ***************************************************************/

#pragma once

// The configuration features that this build supports.  Each plugin library
// that declares them carries this string in its file, so that a program
// writing the configuration (such as Pelican) can check for a feature by
// reading the library, without loading it.
//
// The format is fixed: the prefix "XrdS3HttpFeatures:" followed by feature
// names separated by commas, ending at the NUL.  Only ever add names, and
// add one whenever a configuration that uses it would be silently misread by
// an older build.
//
//   multi-export  httpserver.begin/end and globus.begin/end blocks.
#define XRDS3HTTP_FEATURES "XrdS3HttpFeatures:multi-export"

// Places the feature string in the library being built.  Use it once in one
// source file of each plugin library.
#define XRDS3HTTP_DECLARE_FEATURES                                             \
	__attribute__((used)) static const char g_xrds3http_features[] =           \
		XRDS3HTTP_FEATURES
