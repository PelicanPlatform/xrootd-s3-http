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

// Configuration of the Globus plugin's exports, and how paths are routed to
// them.  None of these tests contact Globus.

#include "../src/GlobusFileSystem.hh"
#include "export_config_fixture.hh"

#include <XrdOss/XrdOssDefaultSS.hh>
#include <XrdOuc/XrdOucEnv.hh>
#include <XrdVersion.hh>

#include <gtest/gtest.h>

#include <memory>
#include <stdexcept>
#include <string>
#include <sys/stat.h>

namespace {

std::string Route(const GlobusFileSystem &fs, const char *path) {
	std::string relative;
	auto exp = fs.ResolvePath(path, relative);
	if (!exp) {
		return "none";
	}
	return exp->getStoragePrefix() + "|" + relative;
}

} // namespace

// The storage system the Globus plugin wraps, which these tests never reach:
// every path they use resolves to an export, or fails to, before that.  It
// lives for the whole process, as it would inside the daemon.
XrdOss *WrappedOss(const std::string &config) {
	XrdVERSIONINFODEF(XrdOssDefault, Oss, XrdVNUMBER, XrdVERSION);
	static XrdSysLogger logger;
	static XrdOss *oss =
		XrdOssDefaultSS(&logger, config.c_str(), XrdOssDefault);
	return oss;
}

class GlobusExportConfigTest : public ExportConfigFixture {
  protected:
	std::unique_ptr<GlobusFileSystem> GlobusFromConfig(const std::string &cfg) {
		auto path = WriteConfig(cfg);
		XrdOucEnv env;
		auto wrapped = WrappedOss(path);
		EXPECT_NE(wrapped, nullptr);
		return std::make_unique<GlobusFileSystem>(wrapped, &m_logger,
												  path.c_str(), &env);
	}
};

TEST_F(GlobusExportConfigTest, SingleExportWithoutBlocks) {
	auto fs = GlobusFromConfig(
		"globus.endpoint_path /collection/dir/\n"
		"globus.storage_prefix /fed\n"
		"globus.transfer_url_base https://transfer.example/endpoint/ID\n");
	EXPECT_EQ(fs->getExportCount(), 1u);
	EXPECT_EQ(Route(*fs, "/fed/x/y"), "/fed|/x/y");
	EXPECT_EQ(Route(*fs, "/fed"), "/fed|/");
	EXPECT_EQ(Route(*fs, "/fedx/y"), "none");

	std::string relative;
	auto exp = fs->ResolvePath("/fed/x", relative);
	ASSERT_NE(exp, nullptr);
	EXPECT_EQ(
		exp->getStatUrl(relative),
		"https://transfer.example/endpoint/ID/stat?path=/collection/dir/x");
	EXPECT_EQ(exp->buildEndpointPath(relative), "/collection/dir/x");
}

TEST_F(GlobusExportConfigTest, BlocksRouteToTheirOwnEndpointPaths) {
	auto fs = GlobusFromConfig(
		"globus.transfer_url_base https://transfer.example/endpoint/ID\n"
		"globus.begin\n"
		"globus.storage_prefix /one\n"
		"globus.endpoint_path /data/one\n"
		"globus.end\n"
		"globus.begin\n"
		"globus.storage_prefix /two\n"
		"globus.endpoint_path /data/two\n"
		"globus.transfer_url_base https://transfer.example/endpoint/OTHER\n"
		"globus.end\n");
	EXPECT_EQ(fs->getExportCount(), 2u);

	std::string relative;
	auto one = fs->ResolvePath("/one/f", relative);
	ASSERT_NE(one, nullptr);
	EXPECT_EQ(one->getStatUrl(relative),
			  "https://transfer.example/endpoint/ID/stat?path=/data/one/f");
	auto two = fs->ResolvePath("/two/f", relative);
	ASSERT_NE(two, nullptr);
	EXPECT_EQ(two->getStatUrl(relative),
			  "https://transfer.example/endpoint/OTHER/stat?path=/data/two/f");
	EXPECT_EQ(fs->ResolvePath("/three/f", relative), nullptr);
}

// A path no export serves is refused without contacting Globus.
TEST_F(GlobusExportConfigTest, UnservedPathIsNotFound) {
	auto fs = GlobusFromConfig(
		"globus.endpoint_path /data\n"
		"globus.storage_prefix /fed\n"
		"globus.transfer_url_base https://transfer.invalid/endpoint/ID\n");
	XrdOucEnv env;
	struct stat sb;
	EXPECT_EQ(fs->Stat("/elsewhere/file", &sb, 0, &env), -ENOENT);
	EXPECT_EQ(fs->Mkdir("/elsewhere/dir", 0755, 1, &env), -ENOENT);
	std::unique_ptr<XrdOssDF> dir(fs->newDir());
	EXPECT_EQ(dir->Opendir("/elsewhere", env), -ENOENT);
}

TEST_F(GlobusExportConfigTest, RejectsBadBlocks) {
	const char *base =
		"globus.transfer_url_base https://transfer.example/endpoint/ID\n";
	for (std::string blocks : {
			 "globus.begin\nglobus.storage_prefix /a\n"
			 "globus.endpoint_path /x\nglobus.end\n"
			 "globus.begin\nglobus.storage_prefix /a\n"
			 "globus.endpoint_path /y\nglobus.end\n",
			 // No endpoint path.
			 "globus.begin\nglobus.storage_prefix /a\nglobus.end\n",
			 "globus.begin\nglobus.storage_prefix /a\n"
			 "globus.endpoint_path /x\n",
		 }) {
		EXPECT_THROW(GlobusFromConfig(base + blocks), std::runtime_error)
			<< blocks;
	}
}
