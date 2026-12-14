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

#include "../src/Posc.hh"
#include "../src/shortfile.hh"

#include <XrdOss/XrdOssDefaultSS.hh>
#include <XrdOuc/XrdOucEnv.hh>
#include <XrdSec/XrdSecEntity.hh>
#include <XrdSys/XrdSysError.hh>
#include <XrdSys/XrdSysLogger.hh>
#include <XrdVersion.hh>

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <fcntl.h>
#include <filesystem>
#include <limits.h>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

class TestPosc : public testing::Test {
  protected:
	virtual std::string GetConfig() {
		std::stringstream ss;
		ss << "oss.localroot " << m_temp_dir << "\n";
		ss << "posc.prefix "
		   << "/posc_test\n"
			  "posc.trace debug\n";
		return ss.str();
	}

	void SetUp() override {
		setenv("XRDINSTANCE", "xrootd", 1);
		char tmp_configfn[] = "/tmp/xrootd-gtest.cfg.XXXXXX";
		int result = mkstemp(tmp_configfn);
		ASSERT_NE(result, -1) << "Failed to create temp file ("
							  << strerror(errno) << ", errno=" << errno << ")";
		m_configfn = std::string(tmp_configfn);
		close(result);

		char temp_dir[] = "/tmp/gtest_temp_xrootd_localroot.XXXXXX";
		char *res2 = mkdtemp(temp_dir);
		ASSERT_TRUE(res2) << "Failed to create temp directory ("
						  << strerror(errno) << ", errno=" << errno << ")";
		m_temp_dir = std::string(temp_dir);

		auto contents = GetConfig();
		ASSERT_FALSE(contents.empty());
		ASSERT_TRUE(writeShortFile(m_configfn, contents, 0))
			<< "Failed to write to temp file (" << strerror(errno)
			<< ", errno=" << errno << ")";

		XrdVERSIONINFODEF(XrdOssDefault, Oss, XrdVNUMBER, XrdVERSION);

		m_logger = std::make_unique<XrdSysLogger>(2, 0);

		m_default_oss = XrdOssDefaultSS(m_logger.get(), GetConfigFile().c_str(),
										XrdOssDefault);
		ASSERT_NE(m_default_oss, nullptr)
			<< "Failed to get default OSS instance";

		std::unique_ptr<XrdSysError> log(
			new XrdSysError(m_logger.get(), "posc_"));
		PoscFileSystem *posc_fs_raw;
		try {
			posc_fs_raw = new PoscFileSystem(m_default_oss, std::move(log),
											 GetConfigFile().c_str(), &m_env);
		} catch (const std::exception &e) {
			FAIL() << "Failed to create PoscFileSystem: " << e.what();
		}
		m_posc_fs.reset(posc_fs_raw);
	}

	void TearDown() override {
		m_posc_fs.reset();
		if (!m_configfn.empty()) {
			auto rv = unlink(m_configfn.c_str());
			ASSERT_EQ(rv, 0) << "Failed to delete temp file ("
							 << strerror(errno) << ", errno=" << errno << ")";
		}
		if (!m_temp_dir.empty()) {
			std::error_code ec;
			auto rv = std::filesystem::remove_all(m_temp_dir, ec);
			ASSERT_NE(rv, -1)
				<< "Failed to delete temp directory (" << ec.message()
				<< ", errno=" << ec.value() << ")";
		}
	}

	std::string GetConfigFile() const { return m_configfn; }

  protected:
	std::string m_temp_dir;
	std::string m_configfn;
	std::unique_ptr<XrdSysLogger> m_logger;
	XrdOucEnv m_env;
	XrdOss *m_default_oss{nullptr};
	std::unique_ptr<PoscFileSystem> m_posc_fs;
};

TEST_F(TestPosc, BasicFileVisibility) {
	std::unique_ptr<XrdOssDF> fp(m_posc_fs->newFile());
	ASSERT_NE(fp, nullptr) << "Failed to create new file object";

	m_env.Put("oss.asize", "0");
	auto rv = fp->Open("/testfile.txt", O_CREAT | O_RDWR, 0644, m_env);
	ASSERT_EQ(rv, 0) << "Failed to open file: " << strerror(-rv);

	rv = m_posc_fs->Stat("/testfile.txt", nullptr, 0, &m_env);
	ASSERT_NE(rv, 0) << "Temporary file is visible";
	ASSERT_EQ(rv, -ENOENT)
		<< "Stat on not-visible file should have resulted in ENOENT: "
		<< strerror(-rv);

	ASSERT_EQ(fp->Close(), 0) << "Failed to close file";

	struct stat sb;
	rv = m_posc_fs->Stat("/testfile.txt", &sb, 0, &m_env);

	ASSERT_EQ(rv, 0) << "Stat on created file failed: " << strerror(-rv);
	ASSERT_TRUE(S_ISREG(sb.st_mode))
		<< "Stat on created file did not return regular file";
	ASSERT_EQ(sb.st_size, 0) << "Stat on created file did not return size 0";

	auto write_size = strlen("Hello, POSC!");
	m_env.Put("oss.asize", std::to_string(write_size).c_str());
	rv = fp->Open("/testfile2.txt", O_CREAT | O_RDWR, 0644, m_env);
	ASSERT_EQ(rv, 0) << "Failed to open file: " << strerror(-rv);
	ASSERT_EQ(fp->Write("Hello, POSC!", 0, write_size), write_size);

	rv = m_posc_fs->Stat("/testfile2.txt", nullptr, 0, &m_env);
	ASSERT_NE(rv, 0) << "Temporary file is visible";
	ASSERT_EQ(rv, -ENOENT)
		<< "Stat on not-visible file should have resulted in ENOENT: "
		<< strerror(-rv);

	ASSERT_EQ(fp->Close(), 0) << "Failed to close file";

	memset(&sb, '\0', sizeof(sb));
	rv = m_posc_fs->Stat("/testfile2.txt", &sb, 0, &m_env);

	ASSERT_EQ(rv, 0) << "Stat on created file failed: " << strerror(-rv);
	ASSERT_TRUE(S_ISREG(sb.st_mode))
		<< "Stat on created file did not return regular file";
	ASSERT_EQ(sb.st_size, write_size)
		<< "Stat on created file did not return size " << write_size;
}

TEST_F(TestPosc, BasicFilesystemVisibility) {
	// Should not be able to stat the POSC directory
	struct stat buff;
	auto rv = m_posc_fs->Stat("/posc_test", &buff);
	ASSERT_NE(rv, 0) << "Expected stat of hidden directory to fail";
	ASSERT_EQ(rv, -ENOENT)
		<< "Expected stat of hidden directory to fail with ENOENT; got "
		<< strerror(errno);

	// Should not be able to create the POSC directory
	rv = m_posc_fs->Mkdir("/posc_test/foo", 0755, 1, &m_env);
	ASSERT_NE(rv, 0) << "Expected mkdir inside POSC dir to fail";
	ASSERT_EQ(rv, -EIO)
		<< "Expected mkdir inside POSC dir to result in an EIO.  Got "
		<< strerror(errno);

	// Listing of the parent directory should not contain the POSC directory
	auto dp_raw = m_posc_fs->newDir();
	ASSERT_NE(dp_raw, nullptr);
	std::unique_ptr<XrdOssDF> dp(dp_raw);
	rv = dp->Opendir("/", m_env);
	ASSERT_EQ(rv, 0) << "Failed to open root directory";
	char fname[NAME_MAX];
	while (((rv = dp->Readdir(fname, NAME_MAX)) == 0) && (fname[0] != '\0')) {
		fprintf(stderr, "File component: %s\n", fname);
	}
	ASSERT_EQ(rv, 0) << "Failed to list directory: " << strerror(-rv);
	ASSERT_EQ(dp->Close(), 0) << "Failed to close root directory";
}

TEST_F(TestPosc, TempfileUpdate) {
	std::unique_ptr<XrdOssDF> fp(m_posc_fs->newFile());
	ASSERT_NE(fp, nullptr) << "Failed to create new file object";

	auto rv = fp->Open("/testfile.txt", O_CREAT | O_RDWR, 0644, m_env);
	ASSERT_EQ(rv, 0) << "Failed to open file: " << strerror(-rv);

	auto pfp = dynamic_cast<PoscFile *>(fp.get());
	ASSERT_NE(fp, nullptr)
		<< "Returned file pointer should be of type PoscFile";

	auto posc_filename = pfp->GetPoscFilename();
	ASSERT_FALSE(posc_filename.empty())
		<< "POSC file is not opened in POSC mode";

	struct stat buff;
	rv = m_default_oss->Stat(posc_filename.c_str(), &buff, 0, &m_env);
	ASSERT_EQ(rv, 0) << "Failed to stat underlying POSC file";

#ifdef __APPLE__
	struct timespec now = buff.st_mtimespec;
#else
	struct timespec now = buff.st_mtim;
#endif

	auto now_chrono = std::chrono::time_point<std::chrono::system_clock,
											  std::chrono::nanoseconds>(
		std::chrono::seconds(now.tv_sec) +
		std::chrono::nanoseconds(now.tv_nsec));

	PoscFile::SetFileUpdateDuration(std::chrono::nanoseconds(100));

	std::this_thread::sleep_for(std::chrono::milliseconds(1500));

	PoscFile::UpdateOpenFiles();

	memset(&buff, '\0', sizeof(buff));
	rv = m_default_oss->Stat(posc_filename.c_str(), &buff, 0, &m_env);
	ASSERT_EQ(rv, 0) << "Failed to stat underlying POSC file";

#ifdef __APPLE__
	now = buff.st_mtimespec;
#else
	now = buff.st_mtim;
#endif

	auto update_chrono = std::chrono::time_point<std::chrono::system_clock,
												 std::chrono::nanoseconds>(
		std::chrono::seconds(now.tv_sec) +
		std::chrono::nanoseconds(now.tv_nsec));

	ASSERT_TRUE(update_chrono > now_chrono)
		<< "POSC file mtime was not updated after UpdateOpenFiles call";

	// Try expiring the user files - shouldn't do anything as the default
	// timeout is quite large.
	m_posc_fs->ExpireFiles();

	rv = m_default_oss->Stat(posc_filename.c_str(), &buff, 0, &m_env);
	ASSERT_EQ(rv, 0) << "Failed to stat underlying POSC file";

	// Decrease the file expiration time, sleep, and then expire again.
	PoscFileSystem::SetFileTimeout(std::chrono::nanoseconds(100));
	std::this_thread::sleep_for(std::chrono::milliseconds(1));

	m_posc_fs->ExpireFiles();

	rv = m_default_oss->Stat(posc_filename.c_str(), &buff, 0, &m_env);
	ASSERT_NE(rv, 0) << "Expire failed to delete underlying user file";
	ASSERT_EQ(rv, -ENOENT) << "Unexpected error when stating POSC file: "
						   << strerror(errno);
}

// Test that POSC creates parent directory on Open() if it doesn't exist
TEST_F(TestPosc, AutoCreateParentDir) {
	std::unique_ptr<XrdOssDF> fp(m_posc_fs->newFile());
	ASSERT_NE(fp, nullptr) << "Failed to create new file object";

	// Parent directory should not exist initially
	struct stat sb;
	auto rv = m_posc_fs->Stat("/subdir", &sb, 0, &m_env);
	ASSERT_EQ(rv, -ENOENT) << "Parent directory should not exist initially";

	// Open should succeed and create the parent directory
	m_env.Put("oss.asize", "0");
	rv = fp->Open("/subdir/testfile.txt", O_CREAT | O_RDWR, 0644, m_env);
	ASSERT_EQ(rv, 0) << "Open should succeed and create parent: "
					 << strerror(-rv);

	// Parent directory should exist now (created on open)
	rv = m_posc_fs->Stat("/subdir", &sb, 0, &m_env);
	ASSERT_EQ(rv, 0) << "Parent directory should exist after open: "
					 << strerror(-rv);
	ASSERT_TRUE(S_ISDIR(sb.st_mode)) << "Parent path should be a directory";

	// File should NOT exist yet (still in POSC temp location)
	rv = m_posc_fs->Stat("/subdir/testfile.txt", &sb, 0, &m_env);
	ASSERT_EQ(rv, -ENOENT) << "File should not exist before close";

	// Close should succeed and move file to final location
	ASSERT_EQ(fp->Close(), 0) << "Failed to close file";

	// Now the file should exist
	rv = m_posc_fs->Stat("/subdir/testfile.txt", &sb, 0, &m_env);
	ASSERT_EQ(rv, 0) << "File should exist after close: " << strerror(-rv);
	ASSERT_TRUE(S_ISREG(sb.st_mode)) << "Path should be a regular file";
}

// A rename may not target the POSC directory.  Otherwise a client allowed to
// write elsewhere could replace another client's in-progress upload, and that
// upload's commit would then publish the replacement at its destination.
TEST_F(TestPosc, RenameIntoPoscDirRefused) {
	std::unique_ptr<XrdOssDF> victim(m_posc_fs->newFile());
	ASSERT_NE(victim, nullptr);
	auto rv = victim->Open("/victim.txt", O_CREAT | O_RDWR, 0644, m_env);
	ASSERT_EQ(rv, 0) << "Failed to open file: " << strerror(-rv);
	auto pfp = dynamic_cast<PoscFile *>(victim.get());
	ASSERT_NE(pfp, nullptr);
	auto posc_filename = pfp->GetPoscFilename();
	ASSERT_FALSE(posc_filename.empty());
	ASSERT_EQ(victim->Write("victim", 0, 6), 6);

	std::unique_ptr<XrdOssDF> other(m_posc_fs->newFile());
	ASSERT_NE(other, nullptr);
	rv = other->Open("/other.txt", O_CREAT | O_RDWR, 0644, m_env);
	ASSERT_EQ(rv, 0) << "Failed to open file: " << strerror(-rv);
	ASSERT_EQ(other->Write("intruder", 0, 8), 8);
	ASSERT_EQ(other->Close(), 0);

	EXPECT_EQ(
		m_posc_fs->Rename("/other.txt", posc_filename.c_str(), &m_env, &m_env),
		-ENOENT);
	struct stat sb;
	EXPECT_EQ(m_posc_fs->Stat("/other.txt", &sb, 0, &m_env), 0)
		<< "Refused rename must leave the source in place";

	ASSERT_EQ(victim->Close(), 0);
	EXPECT_EQ(m_posc_fs->Stat("/victim.txt", &sb, 0, &m_env), 0);
	EXPECT_EQ(sb.st_size, 6) << "Committed upload is not the victim's data";
}

// The staging file goes in a per-user directory named for the client's user
// name.  Whatever the name, that directory is directly under the POSC
// directory, and distinct names get distinct directories.
TEST_F(TestPosc, UserNameCannotEscapePoscDir) {
	std::set<std::string> dirs;
	for (const char *name :
		 {"..", ".", "../escape", "a/b", "a%2Fb", "/abs", "plain"}) {
		XrdSecEntity entity;
		entity.name = const_cast<char *>(name);
		XrdOucEnv env(nullptr, 0, &entity);

		std::unique_ptr<XrdOssDF> fp(m_posc_fs->newFile());
		ASSERT_NE(fp, nullptr);
		auto rv = fp->Open("/user_name_test.txt", O_CREAT | O_RDWR, 0644, env);
		ASSERT_EQ(rv, 0) << "user " << name << ": " << strerror(-rv);
		auto pfp = dynamic_cast<PoscFile *>(fp.get());
		ASSERT_NE(pfp, nullptr);
		auto staged = std::filesystem::path(pfp->GetPoscFilename());
		auto user_dir = staged.lexically_normal().parent_path();
		EXPECT_EQ(user_dir.parent_path(), std::filesystem::path("/posc_test"))
			<< "user " << name << " staged at " << staged;
		dirs.insert(user_dir.string());
		entity.name = nullptr;
		ASSERT_EQ(fp->Close(), 0);
	}
	EXPECT_EQ(dirs.size(), 7u) << "distinct user names share a directory";
}

// Test fixture with a bypass prefix configured
class TestPoscBypass : public TestPosc {
  protected:
	std::string GetConfig() override {
		std::stringstream ss;
		ss << "oss.localroot " << m_temp_dir << "\n";
		ss << "posc.prefix /posc_test\n"
			  "posc.trace debug\n"
			  "posc.bypass /monitoring /other/bypass\n";
		return ss.str();
	}
};

TEST_F(TestPoscBypass, BypassFileVisibleBeforeClose) {
	// Create the monitoring directory first
	auto rv = m_posc_fs->Mkdir("/monitoring", 0755, 1, &m_env);
	ASSERT_EQ(rv, 0) << "Failed to create /monitoring dir: " << strerror(-rv);

	std::unique_ptr<XrdOssDF> fp(m_posc_fs->newFile());
	ASSERT_NE(fp, nullptr) << "Failed to create new file object";

	m_env.Put("oss.asize", "0");
	rv = fp->Open("/monitoring/test.txt", O_CREAT | O_RDWR, 0644, m_env);
	ASSERT_EQ(rv, 0) << "Open under bypass prefix should succeed: "
					 << strerror(-rv);

	// Under a bypass prefix, the file should be visible BEFORE close
	// because POSC is not staging it through a temp file.
	struct stat sb;
	rv = m_posc_fs->Stat("/monitoring/test.txt", &sb, 0, &m_env);
	ASSERT_EQ(rv, 0) << "Bypassed file should be visible before close: "
					 << strerror(-rv);

	ASSERT_EQ(fp->Close(), 0) << "Failed to close file";

	rv = m_posc_fs->Stat("/monitoring/test.txt", &sb, 0, &m_env);
	ASSERT_EQ(rv, 0) << "Bypassed file should exist after close: "
					 << strerror(-rv);
}

TEST_F(TestPoscBypass, NonBypassStillUsesPosc) {
	std::unique_ptr<XrdOssDF> fp(m_posc_fs->newFile());
	ASSERT_NE(fp, nullptr) << "Failed to create new file object";

	m_env.Put("oss.asize", "0");
	auto rv = fp->Open("/normalfile.txt", O_CREAT | O_RDWR, 0644, m_env);
	ASSERT_EQ(rv, 0) << "Failed to open file: " << strerror(-rv);

	// Normal (non-bypassed) files should NOT be visible before close
	rv = m_posc_fs->Stat("/normalfile.txt", nullptr, 0, &m_env);
	ASSERT_EQ(rv, -ENOENT) << "Non-bypassed file should be hidden before close";

	ASSERT_EQ(fp->Close(), 0) << "Failed to close file";

	struct stat sb;
	rv = m_posc_fs->Stat("/normalfile.txt", &sb, 0, &m_env);
	ASSERT_EQ(rv, 0) << "File should exist after close: " << strerror(-rv);
}

TEST_F(TestPoscBypass, BypassNestedPath) {
	// Create the nested directory structure
	auto rv = m_posc_fs->Mkdir("/monitoring/selfTest", 0755, 1, &m_env);
	ASSERT_EQ(rv, 0) << "Failed to create dir: " << strerror(-rv);

	std::unique_ptr<XrdOssDF> fp(m_posc_fs->newFile());
	ASSERT_NE(fp, nullptr) << "Failed to create new file object";

	auto write_size = strlen("test content");
	m_env.Put("oss.asize", std::to_string(write_size).c_str());
	rv = fp->Open("/monitoring/selfTest/self-test-2026.txt", O_CREAT | O_RDWR,
				  0644, m_env);
	ASSERT_EQ(rv, 0) << "Open under nested bypass prefix should succeed: "
					 << strerror(-rv);

	ASSERT_EQ(fp->Write("test content", 0, write_size), write_size);

	// Should be visible before close (bypassed)
	struct stat sb;
	rv = m_posc_fs->Stat("/monitoring/selfTest/self-test-2026.txt", &sb, 0,
						 &m_env);
	ASSERT_EQ(rv, 0) << "Nested bypassed file should be visible before close: "
					 << strerror(-rv);

	ASSERT_EQ(fp->Close(), 0) << "Failed to close file";
}

TEST_F(TestPoscBypass, BypassDoesNotMatchPartialComponent) {
	std::unique_ptr<XrdOssDF> fp(m_posc_fs->newFile());
	ASSERT_NE(fp, nullptr) << "Failed to create new file object";

	// "/monitoringextra" should NOT match the bypass prefix "/monitoring"
	// (path component matching, not string prefix matching)
	auto rv = m_posc_fs->Mkdir("/monitoringextra", 0755, 1, &m_env);
	ASSERT_EQ(rv, 0) << "Failed to create dir: " << strerror(-rv);

	m_env.Put("oss.asize", "0");
	rv = fp->Open("/monitoringextra/test.txt", O_CREAT | O_RDWR, 0644, m_env);
	ASSERT_EQ(rv, 0) << "Failed to open file: " << strerror(-rv);

	// Should NOT be visible before close (not a bypass match)
	rv = m_posc_fs->Stat("/monitoringextra/test.txt", nullptr, 0, &m_env);
	ASSERT_EQ(rv, -ENOENT) << "Partial component match should not bypass POSC";

	ASSERT_EQ(fp->Close(), 0) << "Failed to close file";

	struct stat sb;
	rv = m_posc_fs->Stat("/monitoringextra/test.txt", &sb, 0, &m_env);
	ASSERT_EQ(rv, 0) << "File should exist after close: " << strerror(-rv);
}

// List the entries of `path` through the POSC layer, skipping "." and "..".
static std::vector<std::string>
ListDir(PoscFileSystem &fs, const std::string &path, XrdOucEnv &env, int &rv) {
	std::vector<std::string> entries;
	std::unique_ptr<XrdOssDF> dp(fs.newDir());
	if ((rv = dp->Opendir(path.c_str(), env)) != 0) {
		return entries;
	}
	char fname[NAME_MAX];
	while (((rv = dp->Readdir(fname, NAME_MAX)) == 0) && (fname[0] != '\0')) {
		if (strcmp(fname, ".") && strcmp(fname, "..")) {
			entries.emplace_back(fname);
		}
	}
	dp->Close();
	return entries;
}

static bool Contains(const std::vector<std::string> &entries,
					 const std::string &name) {
	return std::find(entries.begin(), entries.end(), name) != entries.end();
}

// Test fixture with per-export staging directories, including staging
// directories that sit inside their own export and a nested export.
class TestPoscExports : public TestPosc {
  protected:
	std::string GetConfig() override {
		std::stringstream ss;
		ss << "oss.localroot " << m_temp_dir << "\n";
		ss << "posc.prefix /posc_default\n"
			  "posc.export /data /data/.posc\n"
			  "posc.export /data/sub/ /data/sub/.posc-sub/\n"
			  "posc.export /other /staging/other\n"
			  "posc.trace debug\n";
		return ss.str();
	}

	// Open `path` for upload, returning the staging filename used.
	std::string StartUpload(XrdOssDF &fp, const std::string &path) {
		m_env.Put("oss.asize", "0");
		auto rv = fp.Open(path.c_str(), O_CREAT | O_RDWR, 0644, m_env);
		EXPECT_EQ(rv, 0) << "Failed to open " << path << ": " << strerror(-rv);
		auto pfp = dynamic_cast<PoscFile *>(&fp);
		EXPECT_NE(pfp, nullptr);
		return pfp ? pfp->GetPoscFilename() : "";
	}

	const std::vector<std::string> m_all_staging{"/posc_default", "/data/.posc",
												 "/data/sub/.posc-sub",
												 "/staging/other"};
};

TEST_F(TestPoscExports, LongestPrefixRouting) {
	EXPECT_EQ(m_posc_fs->StagingDirFor("/data/file"), "/data/.posc");
	EXPECT_EQ(m_posc_fs->StagingDirFor("/data"), "/data/.posc");
	EXPECT_EQ(m_posc_fs->StagingDirFor("/data/sub/file"),
			  "/data/sub/.posc-sub");
	EXPECT_EQ(m_posc_fs->StagingDirFor("/data/sub/a/b/c"),
			  "/data/sub/.posc-sub");
	// Matching is by path component, not string prefix.
	EXPECT_EQ(m_posc_fs->StagingDirFor("/data/subway/file"), "/data/.posc");
	EXPECT_EQ(m_posc_fs->StagingDirFor("/database/file"), "/posc_default");
	EXPECT_EQ(m_posc_fs->StagingDirFor("/other/a/b"), "/staging/other");
	EXPECT_EQ(m_posc_fs->StagingDirFor("/elsewhere/file"), "/posc_default");

	std::vector<std::filesystem::path> expected(m_all_staging.begin(),
												m_all_staging.end());
	EXPECT_EQ(m_posc_fs->StagingDirs(), expected);
}

TEST_F(TestPoscExports, UploadsStageInTheirExport) {
	const std::vector<std::pair<std::string, std::string>> cases{
		{"/data/file.txt", "/data/.posc/anonymous/in_progress."},
		{"/data/sub/deeper/file.txt",
		 "/data/sub/.posc-sub/anonymous/in_progress."},
		{"/other/file.txt", "/staging/other/anonymous/in_progress."},
		{"/elsewhere/file.txt", "/posc_default/anonymous/in_progress."},
	};
	for (const auto &[path, staging_prefix] : cases) {
		std::unique_ptr<XrdOssDF> fp(m_posc_fs->newFile());
		auto posc_filename = StartUpload(*fp, path);
		EXPECT_EQ(posc_filename.rfind(staging_prefix, 0), 0)
			<< "Upload to " << path << " staged at " << posc_filename;

		struct stat sb;
		EXPECT_EQ(m_default_oss->Stat(posc_filename.c_str(), &sb, 0, &m_env), 0)
			<< "Staging file missing on disk: " << posc_filename;
		EXPECT_EQ(m_posc_fs->Stat(path.c_str(), &sb, 0, &m_env), -ENOENT)
			<< "In-progress upload visible at " << path;

		ASSERT_EQ(fp->Close(), 0) << "Failed to close " << path;
		EXPECT_EQ(m_posc_fs->Stat(path.c_str(), &sb, 0, &m_env), 0)
			<< "Upload missing after close: " << path;
		EXPECT_EQ(m_default_oss->Stat(posc_filename.c_str(), &sb, 0, &m_env),
				  -ENOENT)
			<< "Staging file left behind: " << posc_filename;
	}
}

TEST_F(TestPoscExports, StagingDirsCreatedAtStartup) {
	for (const auto &dir : m_all_staging) {
		struct stat sb;
		ASSERT_EQ(m_default_oss->Stat(dir.c_str(), &sb, 0, &m_env), 0)
			<< "Staging directory not created: " << dir;
		EXPECT_TRUE(S_ISDIR(sb.st_mode)) << dir;
	}
}

TEST_F(TestPoscExports, StagingDirsHidden) {
	// Put an in-progress upload in every staging directory.
	std::vector<std::unique_ptr<XrdOssDF>> uploads;
	std::vector<std::string> posc_files;
	for (const auto &path : {"/data/f", "/data/sub/f", "/other/f", "/top/f"}) {
		uploads.emplace_back(m_posc_fs->newFile());
		posc_files.push_back(StartUpload(*uploads.back(), path));
	}

	for (const auto &dir : m_all_staging) {
		SCOPED_TRACE(dir);
		struct stat sb;
		EXPECT_EQ(m_posc_fs->Stat(dir.c_str(), &sb, 0, &m_env), -ENOENT);
		EXPECT_EQ(m_posc_fs->Stat((dir + "/anonymous").c_str(), &sb, 0, &m_env),
				  -ENOENT);
		EXPECT_EQ(m_posc_fs->Mkdir((dir + "/foo").c_str(), 0755, 1, &m_env),
				  -EIO);
		EXPECT_EQ(m_posc_fs->Unlink((dir + "/anonymous").c_str(), 0, &m_env),
				  -ENOENT);
		EXPECT_EQ(m_posc_fs->Rename(dir.c_str(), "/renamed", &m_env, &m_env),
				  -ENOENT);
		EXPECT_EQ(
			m_posc_fs->Rename("/top", (dir + "/moved").c_str(), &m_env, &m_env),
			-ENOENT);

		char buff[PATH_MAX];
		EXPECT_EQ(m_posc_fs->Lfn2Pfn(dir.c_str(), buff, sizeof(buff)), -ENOENT);
		int rc = 0;
		EXPECT_EQ(m_posc_fs->Lfn2Pfn(dir.c_str(), buff, sizeof(buff), rc),
				  nullptr);
		EXPECT_EQ(rc, -ENOENT);

		int rv;
		ListDir(*m_posc_fs, dir, m_env, rv);
		EXPECT_EQ(rv, -ENOENT) << "Opendir of staging dir should fail";
	}

	// Non-normalized spellings must not reach a staging directory either.
	for (const auto &path :
		 {"/data/./.posc", "/data//.posc/", "/data/sub/../.posc/anonymous",
		  "//posc_default"}) {
		struct stat sb;
		EXPECT_EQ(m_posc_fs->Stat(path, &sb, 0, &m_env), -ENOENT) << path;
	}

	// The in-progress files themselves cannot be opened for reading.
	for (const auto &posc_file : posc_files) {
		std::unique_ptr<XrdOssDF> fp(m_posc_fs->newFile());
		EXPECT_EQ(fp->Open(posc_file.c_str(), O_RDONLY, 0, m_env), -ENOENT)
			<< posc_file;
	}

	// Listings omit the staging directories but nothing else.
	int rv;
	auto root = ListDir(*m_posc_fs, "/", m_env, rv);
	ASSERT_EQ(rv, 0);
	EXPECT_FALSE(Contains(root, "posc_default"));
	EXPECT_TRUE(Contains(root, "data"));
	EXPECT_TRUE(Contains(root, "staging"));
	EXPECT_TRUE(Contains(root, "top"));

	auto data = ListDir(*m_posc_fs, "/data", m_env, rv);
	ASSERT_EQ(rv, 0);
	EXPECT_FALSE(Contains(data, ".posc"));
	EXPECT_TRUE(Contains(data, "sub"));
	EXPECT_FALSE(Contains(data, "f")) << "In-progress upload is listed";

	auto sub = ListDir(*m_posc_fs, "/data/sub", m_env, rv);
	ASSERT_EQ(rv, 0);
	EXPECT_FALSE(Contains(sub, ".posc-sub"));

	auto staging = ListDir(*m_posc_fs, "/staging", m_env, rv);
	ASSERT_EQ(rv, 0);
	EXPECT_FALSE(Contains(staging, "other"));

	for (auto &fp : uploads) {
		EXPECT_EQ(fp->Close(), 0);
	}
	data = ListDir(*m_posc_fs, "/data", m_env, rv);
	ASSERT_EQ(rv, 0);
	EXPECT_TRUE(Contains(data, "f")) << "Finished upload is not listed";
	EXPECT_FALSE(Contains(data, ".posc"));
}

TEST_F(TestPoscExports, RenameOfStagingAncestorRefused) {
	// Renaming /data would carry /data/.posc (and in-progress uploads) along.
	EXPECT_EQ(m_posc_fs->Rename("/data", "/data2", &m_env, &m_env), -EBUSY);
	EXPECT_EQ(m_posc_fs->Rename("/data/sub/", "/sub2", &m_env, &m_env), -EBUSY);

	// Renaming a directory that holds no staging directory still works.
	ASSERT_EQ(m_posc_fs->Mkdir("/data/plain", 0755, 1, &m_env), 0);
	EXPECT_EQ(m_posc_fs->Rename("/data/plain", "/data/plain2", &m_env, &m_env),
			  0);
}

TEST_F(TestPoscExports, ExpiryCoversAllStagingDirs) {
	std::vector<std::unique_ptr<XrdOssDF>> uploads;
	std::vector<std::string> posc_files;
	for (const auto &path : {"/data/f", "/data/sub/f", "/other/f", "/top/f"}) {
		uploads.emplace_back(m_posc_fs->newFile());
		posc_files.push_back(StartUpload(*uploads.back(), path));
	}

	// A negative timeout makes every existing file stale without sleeping.
	PoscFileSystem::SetFileTimeout(std::chrono::hours(-1));
	m_posc_fs->ExpireFiles();
	PoscFileSystem::SetFileTimeout(std::chrono::hours(1));

	for (const auto &posc_file : posc_files) {
		struct stat sb;
		EXPECT_EQ(m_default_oss->Stat(posc_file.c_str(), &sb, 0, &m_env),
				  -ENOENT)
			<< "Stale staging file not expired: " << posc_file;
	}
}

// Every upload is covered by posc.export, so posc.prefix is optional.
class TestPoscExportOnly : public TestPosc {
  protected:
	std::string GetConfig() override {
		std::stringstream ss;
		ss << "oss.localroot " << m_temp_dir << "\n";
		ss << "posc.export /data /data/.posc\n"
			  "posc.bypass /data/monitoring\n"
			  "posc.trace debug\n";
		return ss.str();
	}
};

TEST_F(TestPoscExportOnly, NoDefaultPrefix) {
	EXPECT_EQ(m_posc_fs->StagingDirs(),
			  std::vector<std::filesystem::path>{"/data/.posc"});

	std::unique_ptr<XrdOssDF> fp(m_posc_fs->newFile());
	m_env.Put("oss.asize", "0");
	auto rv = fp->Open("/data/file.txt", O_CREAT | O_RDWR, 0644, m_env);
	ASSERT_EQ(rv, 0) << strerror(-rv);
	EXPECT_EQ(dynamic_cast<PoscFile *>(fp.get())->GetPoscFilename().rfind(
				  "/data/.posc/anonymous/", 0),
			  0);
	ASSERT_EQ(fp->Close(), 0);

	// No staging directory covers this path: the upload is refused rather
	// than written non-atomically.
	std::unique_ptr<XrdOssDF> fp2(m_posc_fs->newFile());
	EXPECT_EQ(fp2->Open("/outside/file.txt", O_CREAT | O_RDWR, 0644, m_env),
			  -EIO);

	// Bypass prefixes still skip staging, even inside an export.
	ASSERT_EQ(m_posc_fs->Mkdir("/data/monitoring", 0755, 1, &m_env), 0);
	std::unique_ptr<XrdOssDF> fp3(m_posc_fs->newFile());
	rv = fp3->Open("/data/monitoring/probe", O_CREAT | O_RDWR, 0644, m_env);
	ASSERT_EQ(rv, 0) << strerror(-rv);
	struct stat sb;
	EXPECT_EQ(m_posc_fs->Stat("/data/monitoring/probe", &sb, 0, &m_env), 0)
		<< "Bypassed file should be visible before close";
	EXPECT_EQ(fp3->Close(), 0);
}

class TestPoscConfigErrors : public TestPosc {
  protected:
	// Returns true if a PoscFileSystem configured with `posc_lines` fails to
	// construct.
	bool ConfigRejected(const std::string &posc_lines) {
		auto fname = m_temp_dir + "/bad.cfg";
		std::string contents =
			"oss.localroot " + m_temp_dir + "\n" + posc_lines + "\n";
		EXPECT_TRUE(writeShortFile(fname, contents, O_CREAT | O_TRUNC));
		std::unique_ptr<XrdSysError> log(
			new XrdSysError(m_logger.get(), "posc_"));
		try {
			std::unique_ptr<PoscFileSystem> fs(new PoscFileSystem(
				m_default_oss, std::move(log), fname.c_str(), &m_env));
		} catch (const std::runtime_error &) {
			return true;
		}
		return false;
	}
};

TEST_F(TestPoscConfigErrors, InvalidExports) {
	// Relative paths.
	EXPECT_TRUE(ConfigRejected("posc.export data /data/.posc"));
	EXPECT_TRUE(ConfigRejected("posc.export /data data/.posc"));
	EXPECT_TRUE(ConfigRejected("posc.prefix posc"));
	// Wrong number of arguments.
	EXPECT_TRUE(ConfigRejected("posc.export /data"));
	EXPECT_TRUE(ConfigRejected("posc.export /data /data/.posc /extra"));
	// Staging directory equal to (or containing) its namespace prefix.
	EXPECT_TRUE(ConfigRejected("posc.export /data /data"));
	EXPECT_TRUE(ConfigRejected("posc.export /data/ /data"));
	EXPECT_TRUE(ConfigRejected("posc.export /data/sub /data"));
	EXPECT_TRUE(ConfigRejected("posc.export /data /"));
	// posc.prefix hiding an export.
	EXPECT_TRUE(ConfigRejected("posc.prefix /data\n"
							   "posc.export /data/sub /data/sub/.posc"));
	// Same namespace prefix twice.
	EXPECT_TRUE(ConfigRejected("posc.export /data /data/.posc\n"
							   "posc.export /data/ /data/.posc2"));
	// Nested staging directories.
	EXPECT_TRUE(ConfigRejected("posc.prefix /posc\n"
							   "posc.export /data /posc/data"));
	// No staging directory at all.
	EXPECT_TRUE(ConfigRejected("posc.trace debug"));
}
