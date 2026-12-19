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

// Shared fixture for the export configuration tests of the HTTP and Globus
// plugins.  They are separate programs because each plugin's testing library
// defines the same XRootD version symbols.

#pragma once

#include <XrdSys/XrdSysLogger.hh>

#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <string>
#include <unistd.h>

class ExportConfigFixture : public ::testing::Test {
  protected:
	void SetUp() override {
		// XRootD only reads plugin directives from the configuration when
		// it runs as a named instance, as it always does inside the daemon.
		setenv("XRDINSTANCE", "xrootd", 1);
		auto tmpl = (std::filesystem::temp_directory_path() /
					 "export-config-test.XXXXXX")
						.string();
		ASSERT_NE(mkdtemp(tmpl.data()), nullptr);
		m_dir = tmpl;
	}

	void TearDown() override { std::filesystem::remove_all(m_dir); }

	// Write `contents` to a fresh config file and return its path.
	std::string WriteConfig(const std::string &contents) {
		auto path = m_dir + "/config" + std::to_string(m_count++) + ".cfg";
		std::ofstream(path) << contents;
		return path;
	}

	XrdSysLogger m_logger;
	std::string m_dir;
	int m_count{0};
};
