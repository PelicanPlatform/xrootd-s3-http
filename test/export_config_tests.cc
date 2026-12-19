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

// Configuration of the HTTP plugin's exports, and how paths are routed to
// them.  None of these tests contact a server: every export sets an explicit
// remote_flavor, so none is probed.

#include "../src/ExportConfig.hh"
#include "../src/HTTPFileSystem.hh"
#include "export_config_fixture.hh"

#include <XrdOuc/XrdOucEnv.hh>

#include <gtest/gtest.h>

#include <memory>
#include <stdexcept>
#include <string>

namespace {

class ExportConfigTest : public ExportConfigFixture {
  protected:
	std::unique_ptr<HTTPFileSystem> HTTPFromConfig(const std::string &cfg) {
		XrdOucEnv env;
		return std::make_unique<HTTPFileSystem>(&m_logger,
												WriteConfig(cfg).c_str(), &env);
	}
};

// The export serving `path` and the object name within it, as one string
// ("<host url>|<object>"), or "none".
std::string Route(const HTTPFileSystem &fs, const char *path) {
	std::string object;
	auto exp = fs.ResolvePath(path, object);
	if (!exp) {
		return "none";
	}
	return exp->getHostUrl() + "|" + object;
}

} // namespace

TEST(NormalizeExportPrefix, CanonicalForms) {
	EXPECT_EQ(NormalizeExportPrefix(""), "");
	EXPECT_EQ(NormalizeExportPrefix("/"), "");
	EXPECT_EQ(NormalizeExportPrefix("//"), "");
	EXPECT_EQ(NormalizeExportPrefix("a"), "/a");
	EXPECT_EQ(NormalizeExportPrefix("/a/"), "/a");
	EXPECT_EQ(NormalizeExportPrefix("/a//b/"), "/a/b");
	EXPECT_EQ(NormalizeExportPrefix("/a/./b"), "/a/b");
}

TEST_F(ExportConfigTest, HTTPSingleExportWithoutBlocks) {
	auto fs = HTTPFromConfig("httpserver.url_base https://one.example/base\n"
							 "httpserver.storage_prefix /fed\n"
							 "httpserver.remote_flavor http\n");
	EXPECT_EQ(fs->getExportCount(), 1u);
	EXPECT_EQ(Route(*fs, "/fed/dir/file"), "https://one.example/base|dir/file");
	EXPECT_EQ(Route(*fs, "/fed"), "https://one.example/base|");
	EXPECT_EQ(Route(*fs, "/other/file"), "none");
	// A prefix matches whole path components only.
	EXPECT_EQ(Route(*fs, "/federation/file"), "none");
}

// With only url_base set, the export serves every path.
TEST_F(ExportConfigTest, HTTPUrlBaseOnlyServesEverything) {
	auto fs = HTTPFromConfig("httpserver.url_base https://one.example/base\n"
							 "httpserver.remote_flavor http\n");
	EXPECT_EQ(Route(*fs, "/any/file"), "https://one.example/base|any/file");
}

// Configured by host name, an export serves the paths under /<host_name>.
TEST_F(ExportConfigTest, HTTPHostNameIsThePrefix) {
	auto fs = HTTPFromConfig("httpserver.host_name one.example\n"
							 "httpserver.host_url https://one.example\n"
							 "httpserver.remote_flavor http\n");
	EXPECT_EQ(Route(*fs, "/one.example/file"), "https://one.example|file");
	EXPECT_EQ(Route(*fs, "/file"), "none");
}

TEST_F(ExportConfigTest, HTTPBlocksRouteByLongestPrefix) {
	auto fs = HTTPFromConfig("httpserver.remote_flavor http\n"
							 "httpserver.begin\n"
							 "httpserver.url_base https://one.example/a\n"
							 "httpserver.storage_prefix /a\n"
							 "httpserver.end\n"
							 "httpserver.begin\n"
							 "httpserver.url_base https://two.example/ab\n"
							 "httpserver.storage_prefix /a/b/\n"
							 "httpserver.end\n");
	EXPECT_EQ(fs->getExportCount(), 2u);
	EXPECT_EQ(Route(*fs, "/a/file"), "https://one.example/a|file");
	EXPECT_EQ(Route(*fs, "/a/b/file"), "https://two.example/ab|file");
	EXPECT_EQ(Route(*fs, "/a/bc/file"), "https://one.example/a|bc/file");
	EXPECT_EQ(Route(*fs, "/a/b"), "https://two.example/ab|");
	EXPECT_EQ(Route(*fs, "/b/file"), "none");
	EXPECT_EQ(Route(*fs, "/"), "none");
}

// A path with a ".." component is not served at all: the remote server
// could resolve it to something outside the export.
TEST_F(ExportConfigTest, HTTPRejectsDotDot) {
	auto fs = HTTPFromConfig("httpserver.url_base https://one.example/base\n"
							 "httpserver.storage_prefix /fed\n"
							 "httpserver.remote_flavor http\n");
	EXPECT_EQ(Route(*fs, "/fed/a/../b"), "none");
	EXPECT_EQ(Route(*fs, "/fed/../etc/passwd"), "none");
	EXPECT_EQ(Route(*fs, "/fed/a/.."), "none");
	EXPECT_EQ(Route(*fs, "/fed/a..b"), "https://one.example/base|a..b");
}

// A path shorter than an export's prefix is not served by that export.
TEST_F(ExportConfigTest, HTTPPathShorterThanPrefix) {
	auto fs = HTTPFromConfig("httpserver.url_base https://one.example\n"
							 "httpserver.storage_prefix /a/b/c\n"
							 "httpserver.remote_flavor http\n");
	EXPECT_EQ(Route(*fs, "/a/b"), "none");
	EXPECT_EQ(Route(*fs, "/a"), "none");
	EXPECT_EQ(Route(*fs, "/"), "none");
}

// Settings outside any block apply to each block that does not set them,
// whether they come before or after the block.
TEST_F(ExportConfigTest, HTTPSettingsOutsideBlocksAreDefaults) {
	auto fs = HTTPFromConfig("httpserver.begin\n"
							 "httpserver.storage_prefix /a\n"
							 "httpserver.end\n"
							 "httpserver.begin\n"
							 "httpserver.storage_prefix /b\n"
							 "httpserver.url_base https://two.example\n"
							 "httpserver.end\n"
							 "httpserver.url_base https://default.example\n"
							 "httpserver.remote_flavor webdav\n");
	EXPECT_EQ(Route(*fs, "/a/f"), "https://default.example|f");
	EXPECT_EQ(Route(*fs, "/b/f"), "https://two.example|f");

	std::string object;
	auto exp = fs->ResolvePath("/b/f", object);
	ASSERT_NE(exp, nullptr);
	EXPECT_EQ(exp->getRemoteFlavor(), "webdav");
}

TEST_F(ExportConfigTest, HTTPRejectsBadBlocks) {
	const char *base = "httpserver.url_base https://one.example\n"
					   "httpserver.remote_flavor http\n";
	for (std::string blocks : {
			 // Two exports with the same prefix, spelled differently.
			 "httpserver.begin\nhttpserver.storage_prefix /a\n"
			 "httpserver.end\nhttpserver.begin\n"
			 "httpserver.storage_prefix /a/\nhttpserver.end\n",
			 // Two exports that both serve every path.
			 "httpserver.begin\nhttpserver.end\n"
			 "httpserver.begin\nhttpserver.storage_prefix /\n"
			 "httpserver.end\n",
			 "httpserver.begin\nhttpserver.begin\nhttpserver.end\n",
			 "httpserver.end\n",
			 "httpserver.begin\nhttpserver.storage_prefix /a\n",
			 "httpserver.begin\nhttpserver.storage_prefix /a\n"
			 "httpserver.remote_flavor ftp\nhttpserver.end\n",
		 }) {
		EXPECT_THROW(HTTPFromConfig(base + blocks), std::runtime_error)
			<< blocks;
	}
}
