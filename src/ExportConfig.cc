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

#include "ExportConfig.hh"

#include <XrdOuc/XrdOucGatherConf.hh>
#include <XrdSys/XrdSysError.hh>

#include <filesystem>

bool GatherExportSettings(
	XrdOucGatherConf &conf, const std::string &plugin, XrdSysError &log,
	const std::function<bool(const char *)> &handle_global,
	std::vector<ExportSettings> &exports) {
	const std::string begin_directive = plugin + ".begin";
	const std::string end_directive = plugin + ".end";

	ExportSettings defaults;
	std::vector<ExportSettings> blocks;
	bool in_block = false;

	while (conf.GetLine()) {
		const char *attribute = conf.GetToken();
		if (!attribute) {
			continue;
		}
		if (begin_directive == attribute) {
			if (in_block) {
				log.Emsg("Config", begin_directive.c_str(),
						 "found inside another block; blocks cannot nest");
				return false;
			}
			in_block = true;
			blocks.emplace_back();
			continue;
		}
		if (end_directive == attribute) {
			if (!in_block) {
				log.Emsg("Config", end_directive.c_str(),
						 "found without a matching", begin_directive.c_str());
				return false;
			}
			in_block = false;
			continue;
		}
		if (handle_global(attribute)) {
			continue;
		}
		const char *value = conf.GetToken();
		if (!value) {
			continue;
		}
		(in_block ? blocks.back() : defaults)[attribute] = value;
	}
	if (in_block) {
		log.Emsg("Config", begin_directive.c_str(), "is missing its",
				 end_directive.c_str());
		return false;
	}

	exports.clear();
	if (blocks.empty()) {
		exports.push_back(std::move(defaults));
		return true;
	}
	for (auto &block : blocks) {
		// insert() keeps the block's own value where it has one.
		block.insert(defaults.begin(), defaults.end());
		exports.push_back(std::move(block));
	}
	return true;
}

bool HasDotDotComponent(const char *path) {
	for (const auto &component : std::filesystem::path(path)) {
		if (component == "..") {
			return true;
		}
	}
	return false;
}

std::string NormalizeExportPrefix(const std::string &prefix) {
	auto normal =
		std::filesystem::path("/" + prefix).lexically_normal().string();
	while (!normal.empty() && normal.back() == '/') {
		normal.pop_back();
	}
	return normal;
}
