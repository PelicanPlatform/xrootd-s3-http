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

#include "stl_string_utils.hh"

#include <functional>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

class XrdOucGatherConf;
class XrdSysError;

// The settings of one export, keyed by the full directive name (for
// example, "httpserver.url_base").
using ExportSettings = std::map<std::string, std::string>;

// Read a plugin's configuration as a list of exports.
//
// Directives between "<plugin>.begin" and "<plugin>.end" describe one export.
// Directives outside any block apply to every export that does not set them
// itself, wherever they appear in the file.  Without any block, the
// directives outside blocks describe the only export.
//
// Each directive takes a single value; a directive without a value is
// ignored, and a later value replaces an earlier one in the same scope.
// `handle_global` is offered every other directive first, with `conf`
// positioned after the directive's name; it returns true if it consumed the
// line (as for "<plugin>.trace").
//
// Returns false, after logging why, if the blocks are malformed.
bool GatherExportSettings(
	XrdOucGatherConf &conf, const std::string &plugin, XrdSysError &log,
	const std::function<bool(const char *)> &handle_global,
	std::vector<ExportSettings> &exports);

// Whether a path has a ".." component.
bool HasDotDotComponent(const char *path);

// Canonical form of an export's path prefix: "/a/b" for a prefix, or the
// empty string for an export that serves every path ("" or "/").
std::string NormalizeExportPrefix(const std::string &prefix);

// The exports of a plugin, each serving the paths under its prefix.
template <typename Export> class ExportTable {
  public:
	// Add an export under a prefix in canonical form.  Returns false if
	// another export already has that prefix.
	bool Add(const std::string &prefix, std::unique_ptr<Export> exp);

	// Find the export with the longest prefix that `path` falls under, and
	// set `object` to the rest of the path.  Returns nullptr if no export
	// serves the path, or if the path has a ".." component, which could
	// name something outside the export once the remote server resolves it.
	Export *Resolve(const char *path, std::string &object) const;

	size_t size() const { return m_exports.size(); }
	bool empty() const { return m_exports.empty(); }

	auto begin() const { return m_exports.begin(); }
	auto end() const { return m_exports.end(); }

  private:
	// Longest prefix first, so the first match is the most specific.
	std::vector<std::pair<std::string, std::unique_ptr<Export>>> m_exports;
};

template <typename Export>
bool ExportTable<Export>::Add(const std::string &prefix,
							  std::unique_ptr<Export> exp) {
	auto it = m_exports.begin();
	for (; it != m_exports.end(); ++it) {
		if (it->first == prefix) {
			return false;
		}
		if (it->first.size() < prefix.size()) {
			break;
		}
	}
	m_exports.emplace(it, prefix, std::move(exp));
	return true;
}

template <typename Export>
Export *ExportTable<Export>::Resolve(const char *path,
									 std::string &object) const {
	if (HasDotDotComponent(path)) {
		return nullptr;
	}
	for (const auto &[prefix, exp] : m_exports) {
		if (parse_path(prefix, path, object) == 0) {
			return exp.get();
		}
	}
	return nullptr;
}
