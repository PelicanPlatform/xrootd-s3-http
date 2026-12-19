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

#include "Posc.hh"
#include "logging.hh"

#include <XrdOuc/XrdOucEnv.hh>
#include <XrdOuc/XrdOucGatherConf.hh>
#include <XrdSec/XrdSecEntity.hh>
#include <XrdSec/XrdSecEntityAttr.hh>
#include <XrdSys/XrdSysError.hh>
#include <XrdSys/XrdSysPlatform.hh>
#include <XrdVersion.hh>

#include <algorithm>
#include <fcntl.h>
#include <functional>
#include <iterator>
#include <sstream>
#include <thread>

using namespace XrdHTTPServer;

PoscFile *PoscFile::m_first = nullptr;
std::mutex PoscFile::m_list_mutex;
std::chrono::steady_clock::duration PoscFile::m_posc_file_update =
	std::chrono::minutes(19);
std::chrono::steady_clock::duration PoscFileSystem::m_posc_file_timeout =
	std::chrono::hours(1);

std::atomic<bool> PoscFileSystem::m_expiry_thread_active{false};
std::mutex PoscFileSystem::m_shutdown_lock;
std::condition_variable PoscFileSystem::m_shutdown_requested_cv;
std::condition_variable PoscFileSystem::m_shutdown_complete_cv;
bool PoscFileSystem::m_shutdown_requested = false;
bool PoscFileSystem::m_shutdown_complete =
	true; // Starts in "true" state as the thread hasn't started

PoscFileSystem::PoscFileSystem(XrdOss *oss, std::unique_ptr<XrdSysError> log,
							   const char *configName, XrdOucEnv *envP)
	: XrdOssWrapper(*oss), m_oss(oss), m_log(std::move(log)) {
	if (!Config(configName)) {
		m_log->Emsg("Initialize", "Failed to configure the POSC layer");
		throw std::runtime_error("Failed to configure the POSC layer");
	}
	InitPosc();
}

PoscFileSystem::PoscFileSystem(XrdOss *oss, std::unique_ptr<XrdSysError> log,
							   const std::string &posc_dir, LogMask log_mask)
	: XrdOssWrapper(*oss), m_oss(oss), m_log(std::move(log)) {
	m_log->setMsgMask(log_mask);
	m_posc_dir = NormalizePath(posc_dir);
	if (!m_posc_dir.is_absolute() || !ValidateStagingDirs()) {
		throw std::runtime_error("Invalid POSC directory: " + posc_dir);
	}
	InitPosc();
}

void PoscFileSystem::InitPosc() {
	bool expected = false;
	if (m_expiry_thread_active.compare_exchange_strong(expected, true)) {
		{
			std::unique_lock lock(m_shutdown_lock);
			m_shutdown_requested = false;
			m_shutdown_complete = false;
		}
		try {
			std::thread t(PoscFileSystem::ExpireThread, this);
			t.detach();
		} catch (const std::system_error &e) {
			m_log->Emsg("Initialize",
						"Failed to create expiry thread:", e.what());
			std::unique_lock lock(m_shutdown_lock);
			m_shutdown_complete = true;
			m_expiry_thread_active.store(false);
		}
	}

	m_log->Emsg("Initialize", "PoscFileSystem initialized");
}

PoscFileSystem::~PoscFileSystem() {
	// Signal the expiry thread to stop and wait for it, preventing
	// use-after-free when this instance is destroyed.
	std::unique_lock lock(m_shutdown_lock);
	m_shutdown_requested = true;
	m_shutdown_requested_cv.notify_one();
	m_shutdown_complete_cv.wait(lock, [] { return m_shutdown_complete; });
	// Allow the next PoscFileSystem instance to launch a new thread.
	m_expiry_thread_active.store(false);
}

int PoscFileSystem::Chmod(const char *path, mode_t mode, XrdOucEnv *env) {
	return VerifyPath(path, &XrdOss::Chmod, path, mode, env);
}

bool PoscFileSystem::Config(const char *configfn) {
	m_log->setMsgMask(LogMask::Error | LogMask::Warning);
	m_bypass_prefixes.clear();
	m_exports.clear();
	m_staging_dirs.clear();
	m_posc_dir.clear();

	XrdOucGatherConf poscConf("posc.prefix posc.export posc.trace posc.bypass",
							  m_log.get());
	int result;
	if ((result = poscConf.Gather(configfn, XrdOucGatherConf::trim_lines)) <
		0) {
		m_log->Emsg("Config", -result, "parsing config file", configfn);
		return false;
	}

	char *val;
	while (poscConf.GetLine()) {
		val = poscConf.GetToken();
		if (!strcmp(val, "trace")) {
			m_log->setMsgMask(0);
			if (!(val = poscConf.GetToken())) {
				m_log->Emsg("Config",
							"posc.trace requires an argument.  Usage: "
							"posc.trace [all|error|warning|info|debug|none]");
				return false;
			}
			do {
				if (!strcmp(val, "all")) {
					m_log->setMsgMask(m_log->getMsgMask() | LogMask::All);
				} else if (!strcmp(val, "error")) {
					m_log->setMsgMask(m_log->getMsgMask() | LogMask::Error);
				} else if (!strcmp(val, "warning")) {
					m_log->setMsgMask(m_log->getMsgMask() | LogMask::Error |
									  LogMask::Warning);
				} else if (!strcmp(val, "info")) {
					m_log->setMsgMask(m_log->getMsgMask() | LogMask::Error |
									  LogMask::Warning | LogMask::Info);
				} else if (!strcmp(val, "debug")) {
					m_log->setMsgMask(m_log->getMsgMask() | LogMask::Error |
									  LogMask::Warning | LogMask::Info |
									  LogMask::Debug);
				} else if (!strcmp(val, "none")) {
					m_log->setMsgMask(0);
				}
			} while ((val = poscConf.GetToken()));
		} else if (!strcmp(val, "prefix")) {
			if (!(val = poscConf.GetToken())) {
				m_log->Emsg("Config", "posc.prefix requires an argument.  "
									  "Usage: posc.prefix posc_directory");
				return false;
			}
			m_posc_dir = NormalizePath(val);
			if (!m_posc_dir.is_absolute()) {
				m_log->Emsg("Config",
							"posc.prefix requires an absolute path.  Usage: "
							"posc.prefix posc_directory");
				return false;
			}
		} else if (!strcmp(val, "export")) {
			static const char *usage =
				"Usage: posc.export namespace_prefix staging_directory";
			char *tok;
			std::string ns_str, staging_str;
			if ((tok = poscConf.GetToken())) {
				ns_str = tok;
			}
			if ((tok = poscConf.GetToken())) {
				staging_str = tok;
			}
			if (ns_str.empty() || staging_str.empty()) {
				m_log->Emsg("Config", "posc.export requires two arguments.",
							usage);
				return false;
			}
			if ((tok = poscConf.GetToken())) {
				m_log->Emsg("Config",
							"posc.export has an unexpected argument:", tok,
							usage);
				return false;
			}
			PoscExport exp{NormalizePath(ns_str), NormalizePath(staging_str)};
			if (!exp.prefix.is_absolute()) {
				m_log->Emsg("Config",
							"posc.export namespace prefix must be absolute:",
							ns_str.c_str(), usage);
				return false;
			}
			if (!exp.staging_dir.is_absolute()) {
				m_log->Emsg("Config",
							"posc.export staging directory must be absolute:",
							staging_str.c_str(), usage);
				return false;
			}
			for (const auto &other : m_exports) {
				if (other.prefix == exp.prefix) {
					m_log->Emsg("Config",
								"posc.export namespace prefix given more than "
								"once:",
								exp.prefix.c_str());
					return false;
				}
			}
			m_log->Log(LogMask::Info, "Config",
					   ("Uploads under " + exp.prefix.string() +
						" will stage in " + exp.staging_dir.string())
						   .c_str());
			m_exports.push_back(std::move(exp));
		} else if (!strcmp(val, "bypass")) {
			if (!(val = poscConf.GetToken())) {
				m_log->Emsg("Config",
							"posc.bypass requires at least one argument.  "
							"Usage: posc.bypass path1 [path2] [...]");
				return false;
			}
			do {
				std::filesystem::path bp(val);
				if (!bp.is_absolute()) {
					m_log->Emsg("Config",
								"posc.bypass paths must be absolute:", val);
					return false;
				}
				m_bypass_prefixes.push_back(std::move(bp));
				m_log->Log(LogMask::Info, "Config",
						   "Added POSC bypass prefix:", val);
			} while ((val = poscConf.GetToken()));
		} else {
			m_log->Emsg("Config", "Unknown configuration directive", val);
			return false;
		}
	}
	if (m_posc_dir.empty() && m_exports.empty()) {
		m_log->Emsg("Config",
					"No POSC staging directory specified but one is required. "
					"Usage: posc.prefix posc_directory and/or "
					"posc.export namespace_prefix staging_directory");
		return false;
	}
	if (!ValidateStagingDirs()) {
		return false;
	}
	for (const auto &staging_dir : m_staging_dirs) {
		if (!EnsureStagingDir(staging_dir)) {
			return false;
		}
	}
	return true;
}

bool PoscFileSystem::ValidateStagingDirs() {
	m_staging_dirs.clear();
	if (!m_posc_dir.empty()) {
		m_staging_dirs.push_back(m_posc_dir);
	}
	for (const auto &exp : m_exports) {
		if (std::find(m_staging_dirs.begin(), m_staging_dirs.end(),
					  exp.staging_dir) == m_staging_dirs.end()) {
			m_staging_dirs.push_back(exp.staging_dir);
		}
	}

	for (const auto &staging_dir : m_staging_dirs) {
		if (staging_dir == staging_dir.root_path()) {
			m_log->Emsg("Config",
						"POSC staging directory may not be the root directory");
			return false;
		}
		// A staging directory is hidden from the namespace; if it equals or
		// contains an export's namespace prefix, it would hide that export.
		for (const auto &exp : m_exports) {
			if (PathHasPrefix(exp.prefix, staging_dir)) {
				m_log->Emsg("Config",
							("POSC staging directory " + staging_dir.string() +
							 " equals or contains the posc.export namespace "
							 "prefix " +
							 exp.prefix.string() +
							 "; it must be a separate directory (e.g., " +
							 (exp.prefix / ".posc").string() + ")")
								.c_str());
				return false;
			}
		}
		// Nested staging directories would confuse the expiry scan (the
		// inner directory looks like a per-user directory of the outer one).
		for (const auto &other : m_staging_dirs) {
			if (&other != &staging_dir && PathHasPrefix(other, staging_dir)) {
				m_log->Emsg("Config",
							("POSC staging directory " + other.string() +
							 " is nested inside staging directory " +
							 staging_dir.string())
								.c_str());
				return false;
			}
		}
	}
	return true;
}

bool PoscFileSystem::EnsureStagingDir(
	const std::filesystem::path &staging_dir) {
	struct stat sb;
	int rv;
	if ((rv = m_oss->Stat(staging_dir.c_str(), &sb, 0, nullptr)) != 0) {
		if (rv == -ENOENT) {
			m_log->Emsg("Config", "POSC directory does not exist",
						staging_dir.c_str());
			if ((rv = m_oss->Mkdir(staging_dir.c_str(), 0755, 1, nullptr)) !=
				0) {
				m_log->Emsg("Config", "Failed to create POSC directory",
							staging_dir.c_str(), strerror(-rv));
				return false;
			}
			m_log->Emsg("Config", "Created POSC directory",
						staging_dir.c_str());
			sb.st_mode = 0755 | S_IFDIR;
		} else {
			m_log->Emsg("Config",
						"POSC directory does not exist or is not accessible",
						staging_dir.c_str());
			return false;
		}
	}
	if (!S_ISDIR(sb.st_mode)) {
		m_log->Emsg("Config", "POSC directory is not a directory",
					staging_dir.c_str());
		return false;
	}
	return true;
}

int PoscFileSystem::Create(const char *tid, const char *path, mode_t mode,
						   XrdOucEnv &env, int opts) {
	// The open flags are passed in opts >> 8. If O_CREAT or O_TRUNC are set,
	// POSC will handle the file creation in Open(), so we should NOT create
	// the file here at the final destination. This prevents an empty file
	// from appearing in the exported directory during upload.
	//
	// However, if the path is under a bypass prefix, we skip the POSC logic
	// and let the create go through directly.
	int open_flags = opts >> 8;
	if ((open_flags & (O_CREAT | O_TRUNC)) && !InBypassPrefix(path)) {
		m_log->Log(LogMask::Debug, "POSC",
				   "Skipping Create for POSC-handled file:", path);
		return 0;
	}
	return VerifyPath(path, &XrdOss::Create, tid, path, mode, env, opts);
}

void PoscFileSystem::ExpireFiles() {
	for (const auto &staging_dir : m_staging_dirs) {
		ExpireStagingDir(staging_dir);
	}
}

void PoscFileSystem::ExpireStagingDir(
	const std::filesystem::path &staging_dir) {
	auto dp_raw = wrapPI.newDir(staging_dir.c_str());
	if (!dp_raw) {
		m_log->Emsg("ExpireFiles",
					"Failed to create directory object for POSC directory",
					staging_dir.c_str());
		return;
	}
	std::unique_ptr<XrdOssDF> dp(dp_raw);
	XrdOucEnv env;
	if (dp->Opendir(staging_dir.c_str(), env) != 0) {
		m_log->Emsg("ExpireFiles", "Failed to open POSC directory",
					staging_dir.c_str());
		return;
	}

	int rv;
	char buff[MAXPATHLEN];
	struct stat sb;
	bool supportsStatRet = dp->StatRet(&sb) == 0;
	while ((rv = dp->Readdir(buff, sizeof(buff))) == 0) {
		if (buff[0] == '\0') {
			// No more entries
			break;
		}
		if (!strcmp(buff, ".") || !strcmp(buff, "..") || buff[0] == '.') {
			// Skip current, parent, and hidden directory entries
			continue;
		}

		XrdSecEntity secEnt = {};
		secEnt.name = buff;
		XrdOucEnv userEnv(nullptr, 0, &secEnt);

		if (supportsStatRet) {
			if (S_ISDIR(sb.st_mode)) {
				ExpireUserFiles(staging_dir, userEnv);
			}
		} else {
			auto destPath = staging_dir / buff;
			rv = wrapPI.Stat(destPath.c_str(), &sb, 0, &userEnv);
			if (rv == 0) {
				if (S_ISDIR(sb.st_mode)) {
					ExpireUserFiles(staging_dir, userEnv);
				}
			} else if (m_log->getMsgMask() & LogMask::Warning) {
				std::stringstream ss;
				ss << "Failed to stat " << destPath.c_str()
				   << " when scanning POSC directory: " << strerror(errno);
				m_log->Log(LogMask::Warning, "ExpireFiles", ss.str().c_str());
			}
		}
	}
	if (rv) {
		m_log->Emsg("ExpireFiles", "Error reading POSC directory",
					staging_dir.c_str(), strerror(-rv));
	}
	dp->Close();
}

void PoscFileSystem::ExpireThread(PoscFileSystem *fs) {
	while (true) {
		{
			std::unique_lock lock(m_shutdown_lock);
			m_shutdown_requested_cv.wait_for(lock, std::chrono::seconds(5), [] {
				return m_shutdown_requested;
			});
			if (m_shutdown_requested) {
				break;
			}
		}

		PoscFile::UpdateOpenFiles();

		fs->ExpireFiles();
	}
	std::unique_lock lock(m_shutdown_lock);
	m_shutdown_complete = true;
	m_shutdown_complete_cv.notify_one();
}

void PoscFileSystem::ExpireUserFiles(const std::filesystem::path &staging_dir,
									 XrdOucEnv &env) {
	if (!env.secEnv() || !env.secEnv()->name || (*env.secEnv()->name) == '\0') {
		m_log->Log(LogMask::Debug, "ExpireUserFiles",
				   "Skipping expiry for anonymous or invalid user");
		return;
	}
	auto user_posc_dir = staging_dir / env.secEnv()->name;
	m_log->Log(LogMask::Debug, "Expiring all files inside directory",
			   user_posc_dir.c_str());

	auto dp_raw = wrapPI.newDir(user_posc_dir.c_str());
	if (!dp_raw) {
		m_log->Emsg("ExpireUserFiles",
					"Failed to create directory object for POSC user directory",
					user_posc_dir.c_str());
		return;
	}
	std::unique_ptr<XrdOssDF> dp(dp_raw);
	if (dp->Opendir(user_posc_dir.c_str(), env) != 0) {
		m_log->Emsg("ExpireUserFiles", "Failed to open POSC user directory",
					user_posc_dir.c_str());
		return;
	}
	int rv;
	char buff[NAME_MAX];
	auto oldest_acceptable =
		std::chrono::system_clock::now() - m_posc_file_timeout;
	struct stat sb;
	memset(&sb, '\0', sizeof(sb));
	auto supportsStatRet = dp->StatRet(&sb) == 0;
	while ((rv = dp->Readdir(buff, NAME_MAX)) == 0) {
		if (buff[0] == '\0') {
			// No more entries
			break;
		}
		if (strncmp(buff, "in_progress.", strlen("in_progress."))) {
			// Skip current, parent, and hidden directory entries
			continue;
		}
		if (!supportsStatRet) {
			auto destPath = user_posc_dir / buff;
			rv = wrapPI.Stat(destPath.c_str(), &sb, 0, &env);
			if (rv) {
				m_log->Log(LogMask::Warning, "ExpireUserFiles",
						   "Failed to stat POSC file", destPath.c_str(),
						   strerror(-rv));
				continue;
			}
		}

		if (sb.st_mode & S_IFDIR) {
			// Skip directories
			continue;
		}
#ifdef __APPLE__
		struct timespec file_mtime = sb.st_mtimespec;
		file_mtime.tv_sec = sb.st_mtimespec.tv_sec;
#else
		struct timespec file_mtime = sb.st_mtim;
#endif
		auto file_mtime_tp = std::chrono::system_clock::time_point(
			std::chrono::duration_cast<std::chrono::system_clock::duration>(
				std::chrono::seconds(file_mtime.tv_sec) +
				std::chrono::nanoseconds(file_mtime.tv_nsec)));
		if (file_mtime_tp >= oldest_acceptable) {
			// File is still in use, skip it
			continue;
		}

		// File is stale, remove it
		auto full_path = user_posc_dir / buff;
		if ((rv = wrapPI.Unlink(full_path.c_str(), 0, &env)) != 0) {
			m_log->Emsg("ExpireUserFiles", "Failed to remove stale POSC file",
						full_path.c_str(), strerror(-rv));
			continue;
		}
		m_log->Log(LogMask::Debug, "POSC", "Removed stale POSC file",
				   full_path.c_str());
	}
	if (rv) {
		m_log->Emsg("ExpireFiles", "Error reading POSC directory",
					user_posc_dir.c_str(), strerror(-rv));
	}
	dp->Close();
}

bool PoscFileSystem::PathHasPrefix(const std::filesystem::path &path,
								   const std::filesystem::path &prefix) {
	auto path_iter = path.begin();
	for (auto pfx_iter = prefix.begin(); pfx_iter != prefix.end();
		 ++pfx_iter, ++path_iter) {
		// The path has fewer components than the prefix; hence it is
		// not contained inside.
		if (path_iter == path.end()) {
			return false;
		}
		if (*pfx_iter != *path_iter) {
			return false;
		}
	}
	// All components of the prefix match the beginning of the path.
	return true;
}

std::filesystem::path
PoscFileSystem::NormalizePath(const std::filesystem::path &path) {
	auto result = path.lexically_normal();
	// "/a/b/" normalizes to "/a/b/" whose final component is empty; drop it
	// so that "/a/b/" and "/a/b" compare equal component-wise.
	if (!result.has_filename() && result.has_relative_path()) {
		result = result.parent_path();
	}
	return result;
}

bool PoscFileSystem::InPoscDir(const std::filesystem::path &path) const {
	// Normalize so that, e.g., "/ns/./.posc" or "/ns//.posc" cannot be used
	// to reach a staging directory.
	auto normalized = NormalizePath(path);
	for (const auto &staging_dir : m_staging_dirs) {
		if (PathHasPrefix(normalized, staging_dir)) {
			return true;
		}
	}
	return false;
}

bool PoscFileSystem::ContainsPoscDir(const std::filesystem::path &path) const {
	auto normalized = NormalizePath(path);
	if (normalized.empty()) {
		return false;
	}
	for (const auto &staging_dir : m_staging_dirs) {
		if (staging_dir != normalized &&
			PathHasPrefix(staging_dir, normalized)) {
			return true;
		}
	}
	return false;
}

std::filesystem::path
PoscFileSystem::StagingDirFor(const std::filesystem::path &path) const {
	auto normalized = NormalizePath(path);
	const PoscExport *best = nullptr;
	std::ptrdiff_t best_len = -1;
	for (const auto &exp : m_exports) {
		if (!PathHasPrefix(normalized, exp.prefix)) {
			continue;
		}
		auto len = std::distance(exp.prefix.begin(), exp.prefix.end());
		if (len > best_len) {
			best = &exp;
			best_len = len;
		}
	}
	return best ? best->staging_dir : m_posc_dir;
}

bool PoscFileSystem::InBypassPrefix(const std::filesystem::path &path) const {
	for (const auto &prefix : m_bypass_prefixes) {
		if (PathHasPrefix(path, prefix)) {
			return true;
		}
	}
	return false;
}

// Turn a user name into a single path component, so a staging file always
// lands in a per-user directory directly under the POSC directory.  Appended
// as is, a name of ".." would name the POSC directory's parent, a "/" would
// add levels, and a leading "/" would replace the path.  Escaping '%' as well
// keeps the mapping one-to-one.
static std::string UserDirComponent(const char *name) {
	std::string out;
	for (const char *c = name; *c; c++) {
		if (*c == '/') {
			out += "%2F";
		} else if (*c == '%') {
			out += "%25";
		} else {
			out += *c;
		}
	}
	if (out == ".") {
		return "%2E";
	}
	if (out == "..") {
		return "%2E%2E";
	}
	return out;
}

std::string PoscFileSystem::GeneratePoscFile(const char *path, XrdOucEnv &env) {
	std::filesystem::path posc_filename = StagingDirFor(path);
	if (posc_filename.empty()) {
		return "";
	}
	if (env.secEnv() && env.secEnv()->name && (*env.secEnv()->name) != '\0') {
		posc_filename /= UserDirComponent(env.secEnv()->name);
	} else {
		posc_filename /= "anonymous";
	}
	posc_filename /= "in_progress." + std::to_string(time(NULL)) + "." +
					 std::to_string(rand() % 1000000);

	return posc_filename.string();
}

int PoscFileSystem::Lfn2Pfn(const char *Path, char *buff, int blen) {
	return VerifyPath(Path,
					  static_cast<int (XrdOss::*)(const char *, char *, int)>(
						  &XrdOss::Lfn2Pfn),
					  Path, buff, blen);
}

const char *PoscFileSystem::Lfn2Pfn(const char *Path, char *buff, int blen,
									int &rc) {
	if (InPoscDir(Path)) {
		rc = -ENOENT;
		return nullptr;
	}
	return wrapPI.Lfn2Pfn(Path, buff, blen, rc);
}

int PoscFileSystem::Mkdir(const char *path, mode_t mode, int mkpath,
						  XrdOucEnv *envP) {
	// Returning the default -ENOENT as in other calls doesn't apply to mkdir
	// as the ENOENT would refer to the parent directory (which may exist).
	// Treat a mkdir inside the POSC directory as if it was an I/O error.
	if (InPoscDir(path)) {
		m_log->Log(LogMask::Debug, "POSC",
				   "Path is inside POSC directory; returning EIO", path);
		return -EIO;
	}
	return wrapPI.Mkdir(path, mode, mkpath, envP);
}

XrdOssDF *PoscFileSystem::newFile(char const *user) {
	std::unique_ptr<XrdOssDF> wrapped(m_oss->newFile(user));
	return new PoscFile(std::move(wrapped), *m_log, *m_oss, *this);
}

XrdOssDF *PoscFileSystem::newDir(char const *user) {
	std::unique_ptr<XrdOssDF> wrapped(m_oss->newDir(user));
	return new PoscDir(std::move(wrapped), *m_log, *this);
}

int PoscFileSystem::Reloc(const char *tident, const char *path,
						  const char *cgName, const char *anchor) {
	if (!path || !cgName) {
		return -ENOENT;
	}

	if (InPoscDir(path)) {
		m_log->Log(LogMask::Debug, "POSC",
				   "Failing relocation as source path is in POSC directory",
				   path);
		return -ENOENT;
	}
	if (InPoscDir(cgName)) {
		m_log->Log(LogMask::Debug, "POSC",
				   "Failing relocation as destination path in POSC directory",
				   cgName);
		return -ENOENT;
	}

	return wrapPI.Reloc(tident, path, cgName, anchor);
}

int PoscFileSystem::Remdir(const char *path, int Opts, XrdOucEnv *envP) {
	return VerifyPath(path, &XrdOss::Remdir, path, Opts, envP);
}

int PoscFileSystem::Rename(const char *oPath, const char *nPath,
						   XrdOucEnv *oEnvP, XrdOucEnv *nEnvP) {
	if (!oPath || !nPath) {
		return -ENOENT;
	}

	if (InPoscDir(oPath)) {
		m_log->Log(LogMask::Debug, "POSC",
				   "Failing rename as source path in POSC directory", oPath);
		return -ENOENT;
	}
	if (InPoscDir(nPath)) {
		m_log->Log(LogMask::Debug, "POSC",
				   "Failing rename as destination path in POSC directory",
				   nPath);
		return -ENOENT;
	}
	// Renaming a directory that holds a staging directory would move the
	// staging directory (and in-progress uploads) along with it.
	if (ContainsPoscDir(oPath)) {
		m_log->Log(LogMask::Debug, "POSC",
				   "Failing rename as source path contains a POSC directory",
				   oPath);
		return -EBUSY;
	}

	return wrapPI.Rename(oPath, nPath, oEnvP, nEnvP);
}

void PoscFileSystem::Shutdown() {
	std::unique_lock lock(m_shutdown_lock);
	m_shutdown_requested = true;
	m_shutdown_requested_cv.notify_one();

	m_shutdown_complete_cv.wait(lock, [] { return m_shutdown_complete; });
}

int PoscFileSystem::Stat(const char *path, struct stat *buff, int opts,
						 XrdOucEnv *env) {
	return VerifyPath(path, &XrdOss::Stat, path, buff, opts, env);
}

int PoscFileSystem::StatFS(const char *path, char *buff, int &blen,
						   XrdOucEnv *env) {
	return VerifyPath(path, &XrdOss::StatFS, path, buff, blen, env);
}

int PoscFileSystem::StatLS(XrdOucEnv &env, const char *path, char *buff,
						   int &blen) {
	return VerifyPath(path, &XrdOss::StatLS, env, path, buff, blen);
}

int PoscFileSystem::StatPF(const char *path, struct stat *buff, int opts) {
	return VerifyPath(
		path,
		static_cast<int (XrdOss::*)(const char *, struct stat *, int)>(
			&XrdOss::StatPF),
		path, buff, opts);
}

int PoscFileSystem::StatPF(const char *path, struct stat *buff) {
	return VerifyPath(path,
					  static_cast<int (XrdOss::*)(const char *, struct stat *)>(
						  &XrdOss::StatPF),
					  path, buff);
}

int PoscFileSystem::StatVS(XrdOssVSInfo *vsP, const char *sname, int updt) {
	// `sname` is a space name (and may be null), not a path.
	return wrapPI.StatVS(vsP, sname, updt);
}

int PoscFileSystem::StatXA(const char *path, char *buff, int &blen,
						   XrdOucEnv *env) {
	return VerifyPath(path, &XrdOss::StatXA, path, buff, blen, env);
}

int PoscFileSystem::StatXP(const char *path, unsigned long long &attr,
						   XrdOucEnv *env) {
	return VerifyPath(path, &XrdOss::StatXP, path, attr, env);
}

int PoscFileSystem::Truncate(const char *path, unsigned long long fsize,
							 XrdOucEnv *env) {
	return VerifyPath(path, &XrdOss::Truncate, path, fsize, env);
}

int PoscFileSystem::Unlink(const char *path, int Opts, XrdOucEnv *env) {
	return VerifyPath(path, &XrdOss::Unlink, path, Opts, env);
}

template <class Fn, class... Args>
int PoscFileSystem::VerifyPath(std::string_view path, Fn &&fn, Args &&...args) {
	if (InPoscDir(path)) {
		m_log->Log(LogMask::Debug, "POSC",
				   "Path is inside POSC directory; returning ENOENT",
				   path.data());
		return -ENOENT;
	}

	// Invoke the provided method `fn` on the underlying XrdOss object we are
	// wrapping (`wrapPI`). This template is agnostic to the actual arguments to
	// the method; they are just forwarded straight through.
	//
	// For example, if this object is wrapping an `S3FileSystem` object, then
	//    ```
	//    std::invoke(&XrdOss::Open, wrapPI, std::forward<Args>("/foo",
	//    O_RDONLY, 0, nullptr));
	//    ```
	// is just a funky way of saying `wrapPI->Open("/foo", O_RDONLY, 0,
	// nullptr);`
	return std::invoke(fn, wrapPI, std::forward<Args>(args)...);
}

PoscDir::~PoscDir() {}

int PoscDir::Opendir(const char *path, XrdOucEnv &env) {
	if (!path) {
		return -ENOENT;
	}
	if (m_posc_fs.InPoscDir(path)) {
		m_log.Log(LogMask::Debug, "Opendir",
				  "Ignoring directory as it is in the POSC temporary directory",
				  path);
		return -ENOENT;
	}
	m_prefix = path;
	return wrapDF.Opendir(path, env);
}

int PoscDir::Readdir(char *buff, int blen) {
	while (true) {
		auto rc = wrapDF.Readdir(buff, blen);
		if (rc) {
			if (m_stat_external) {
				memset(m_stat_external, '\0', sizeof(*m_stat_external));
			}
			return rc;
		}
		// If the auto-stat protocol is supported, then the Readdir will have
		// populated the stat buffer.  Copy it over to the user-provided one.
		// Note that we have our internal `struct stat` to prevent potential
		// bugs where ignored / invisible directory entries are leaked out
		// to the caller.
		if (m_stat_external) {
			memcpy(m_stat_external, &m_stat, sizeof(*m_stat_external));
		}
		if (*buff == '\0') {
			return 0;
		} else if (!strcmp(buff, ".") || !strcmp(buff, "..")) {
			// Always permit special current and parent directory links for
			// `Readdir`.  They allow the users of the XrdHttp web interface
			// to navigate the directory hierarchy through the rendered HTML.
			// If they're actually used to construct a path, they will get
			// normalized out by the XrdOfs layer before being passed back to
			// the XrdOss layer (this class).
			return 0;
		}
		auto path = m_prefix / std::string_view(buff, strnlen(buff, blen));
		if (m_posc_fs.InPoscDir(path)) {
			if (m_log.getMsgMask() & LogMask::Debug) {
				m_log.Log(LogMask::Debug, "Readdir",
						  "Ignoring directory component as it is in the POSC "
						  "directory",
						  path.string().c_str());
			}
			if (m_stat_external) {
				memset(m_stat_external, '\0', sizeof(*m_stat_external));
			}
		} else {
			return 0;
		}
	}
}

// Saves the provided pointer to internal memory if the
// wrapped directory supports the "auto stat" protocol.
//
int PoscDir::StatRet(struct stat *buff) {
	auto rc = wrapDF.StatRet(&m_stat);
	m_stat_external = rc ? nullptr : buff;
	return rc;
}

int PoscDir::Close(long long *retsz) {
	m_prefix.clear();
	return wrapDF.Close(retsz);
}

PoscFile::~PoscFile() {
	if (m_posc_entity) {
		if (m_posc_entity->name) {
			free(m_posc_entity->name);
		}
		if (m_posc_entity->host) {
			free(m_posc_entity->host);
		}
		if (m_posc_entity->vorg) {
			free(m_posc_entity->vorg);
		}
		if (m_posc_entity->role) {
			free(m_posc_entity->role);
		}
		if (m_posc_entity->grps) {
			free(m_posc_entity->grps);
		}
		if (m_posc_entity->creds) {
			free(m_posc_entity->creds);
		}
		if (m_posc_entity->endorsements) {
			free(m_posc_entity->endorsements);
		}
		if (m_posc_entity->moninfo) {
			free(m_posc_entity->moninfo);
		}
	}

	RemoveFromList();
}

void PoscFile::CopySecEntity(const XrdSecEntity &in) {
	m_posc_entity.reset(new XrdSecEntity());
	if (in.name) {
		m_posc_entity->name = strdup(in.name);
	}
	if (in.host) {
		m_posc_entity->host = strdup(in.host);
	}
	if (in.vorg) {
		m_posc_entity->vorg = strdup(in.vorg);
	}
	if (in.role) {
		m_posc_entity->role = strdup(in.role);
	}
	if (in.grps) {
		m_posc_entity->grps = strdup(in.grps);
	}
	if (in.creds && in.credslen > 0) {
		m_posc_entity->creds = strdup(in.creds);
		m_posc_entity->credslen = in.credslen;
	}
	if (in.endorsements) {
		m_posc_entity->endorsements = strdup(in.endorsements);
	}
	if (in.moninfo) {
		m_posc_entity->moninfo = strdup(in.moninfo);
	}

	if (!in.eaAPI) {
		return;
	}
	XrdSecEntityAttrCopy copyObj(*m_posc_entity->eaAPI);
	in.eaAPI->List(copyObj);
}

int PoscFile::Close(long long *retsz) {
	if (m_posc_filename.empty()) {
		return wrapDF.Close(retsz);
	}

	// Remove from the open-file tracking list before processing the close.
	// This must happen before wrapDF.Close() to prevent a re-open on the
	// same PoscFile from creating a self-referential cycle in the list:
	// Open #1 adds to list → Close #1 (without removal) → Open #2 adds
	// again with m_first==this → m_next=this → cycle → infinite loop in
	// UpdateOpenFiles / dangling m_first after destruction.
	RemoveFromList();

	auto close_rv = wrapDF.Close(retsz);
	if (close_rv) {
		m_oss.Unlink(m_posc_filename.c_str(), 0, m_posc_env.get());
		m_posc_filename.clear();
		return close_rv;
	}

	auto rv =
		m_oss.Chmod(m_posc_filename.c_str(), m_posc_mode, m_posc_env.get());
	if (rv) {
		m_log.Log(LogMask::Error, "POSC", "Failed to set POSC file mode",
				  m_posc_filename.c_str(), strerror(-rv));

		m_oss.Unlink(m_posc_filename.c_str(), 0, m_posc_env.get());
		m_posc_filename.clear();
		return -EIO;
	}

	// Expected file size is advisory; if it is present, verify it matches
	// before persisting Otherwise, we don't know the expected file size, so we
	// don't verify it and just persist the file.
	if (m_expected_size > 0) {
		struct stat sb;
		rv = m_oss.Stat(m_posc_filename.c_str(), &sb, 0, m_posc_env.get());
		if (rv) {
			m_log.Log(LogMask::Error, "POSC", "Failed to stat POSC file",
					  m_posc_filename.c_str(), strerror(-rv));
			m_oss.Unlink(m_posc_filename.c_str(), 0, m_posc_env.get());
			m_posc_filename.clear();
			return -EIO;
		}
		if (sb.st_size != m_expected_size) {
			std::stringstream ss;
			m_log.Log(LogMask::Error, "POSC", ss.str().c_str(),
					  m_posc_filename.c_str());
			m_oss.Unlink(m_posc_filename.c_str(), 0, m_posc_env.get());
			m_posc_filename.clear();
			return -EIO;
		}
	}

	// At this point, we either don't know the expected file size, or the file
	// size matches the expected size. So we can persist the file.

	rv = m_oss.Rename(m_posc_filename.c_str(), m_orig_filename.c_str(),
					  m_posc_env.get(), m_posc_env.get());
	if (rv) {
		std::stringstream ss;
		ss << "Failed to rename POSC file " << m_posc_filename << " to "
		   << m_orig_filename << ": " << strerror(-rv);
		m_log.Log(LogMask::Error, "POSC", ss.str().c_str());

		m_oss.Unlink(m_posc_filename.c_str(), 0, m_posc_env.get());
		m_posc_filename.clear();
		// Preserve the actual error (e.g. EISDIR when destination is a
		// directory) so XRootD can map it to the correct HTTP status (e.g. 409
		// Conflict).
		return rv;
	}
	m_posc_filename.clear();
	return 0;
}

int PoscFile::Open(const char *path, int Oflag, mode_t Mode, XrdOucEnv &env) {
	if (m_posc_fs.InPoscDir(path)) {
		m_log.Log(LogMask::Debug, "POSC",
				  "Failing file open as path is in POSC directory", path);
		return -ENOENT;
	}

	if ((Oflag & (O_CREAT | O_TRUNC)) == 0) {
		return wrapDF.Open(path, Oflag, Mode, env);
	}

	// If the path is under a bypass prefix, skip POSC and open directly.
	// Clear any POSC state from a prior Open() on this reused PoscFile.
	if (m_posc_fs.InBypassPrefix(path)) {
		m_log.Log(LogMask::Debug, "POSC",
				  "Bypassing POSC for path under bypass prefix:", path);
		m_posc_filename.clear();
		m_orig_filename.clear();
		return wrapDF.Open(path, Oflag, Mode, env);
	}

	// Ensure the parent directory exists; create it if needed.
	std::filesystem::path path_fs(path);
	auto parent_path = path_fs.parent_path();
	if (!parent_path.empty()) {
		struct stat sb;
		auto rv = m_oss.Stat(parent_path.c_str(), &sb, 0, &env);
		if (rv != 0) {
			if (rv == -ENOENT) {
				// Parent directory does not exist: create it (recursively)
				m_log.Log(LogMask::Debug, "POSC",
						  "Parent path does not exist; creating it",
						  parent_path.c_str());
				auto mkdir_rv =
					m_oss.Mkdir(parent_path.c_str(), 0755, /*mkpath=*/1, &env);
				if (mkdir_rv != 0) {
					m_log.Log(LogMask::Error, "POSC",
							  "Failed to create parent path",
							  parent_path.c_str(), strerror(-mkdir_rv));
					return mkdir_rv;
				}
			} else {
				m_log.Log(LogMask::Debug, "POSC",
						  "Failing file open as parent path is not accessible",
						  parent_path.c_str());
				return rv;
			}
		} else if (!S_ISDIR(sb.st_mode)) {
			m_log.Log(LogMask::Debug, "POSC",
					  "Failing file open as parent path is not a directory",
					  parent_path.c_str());
			return -ENOENT;
		}
	}

	if (env.secEnv()) {
		CopySecEntity(*env.secEnv());
	}
	int envlen;
	auto envbuff = env.Env(envlen);
	m_posc_env.reset(new XrdOucEnv(envbuff, envlen, m_posc_entity.get()));
	m_posc_mode = Mode;

	// Extract expected file size from oss.asize if available
	char *asize_char = env.Get("oss.asize");
	if (asize_char) {
		char *endptr;
		long long asize = strtoll(asize_char, &endptr, 10);
		if (endptr != asize_char && *endptr == '\0' && asize >= 0) {
			m_expected_size = static_cast<off_t>(asize);
			m_log.Log(LogMask::Debug, "POSC", "Expected file size:",
					  std::to_string(m_expected_size).c_str());
		}
	}

	m_posc_mtime.store(
		std::chrono::system_clock::now().time_since_epoch().count(),
		std::memory_order_relaxed);
	for (int idx = 0; idx < 10; ++idx) {
		m_posc_filename = m_posc_fs.GeneratePoscFile(path, env);
		if (m_posc_filename.empty()) {
			m_log.Log(LogMask::Error, "POSC",
					  "No POSC staging directory configured for path (add a "
					  "posc.export or posc.prefix line covering it):",
					  path);
			return -EIO;
		}

		auto rv = wrapDF.Open(m_posc_filename.c_str(), Oflag | O_EXCL | O_CREAT,
							  0600, env);
		if (rv >= 0) {
			m_log.Log(LogMask::Debug, "POSC", "Opened POSC file",
					  m_posc_filename.c_str());
			m_orig_filename = path;

			// Add this open file to the list of POSC files.
			std::unique_lock lock(m_list_mutex);
			if (m_first) {
				m_next = m_first;
				m_first->m_prev = this;
			}
			m_first = this;

			return rv;
		} else if (rv == -ENOENT) {
			// The per-user POSC directory does not exist; create it.
			std::filesystem::path posc_dir =
				std::filesystem::path(m_posc_filename).parent_path();
			m_log.Log(LogMask::Debug, "POSC",
					  "POSC sub-directory is needed for file creation:",
					  posc_dir.c_str());
			auto mkdir_rv = m_oss.Mkdir(posc_dir.c_str(), 0700, 1, &env);
			if (mkdir_rv != 0) {
				m_log.Log(LogMask::Error, "POSC",
						  "Failed to create POSC sub-directory",
						  posc_dir.c_str(), strerror(-mkdir_rv));
				return -EIO;
			}
		} else if (rv == -EINTR) {
			m_log.Log(LogMask::Debug, "POSC",
					  "POSC file creation interrupted; retrying",
					  m_posc_filename.c_str());
		} else if (rv != -EEXIST) {
			m_log.Log(LogMask::Error, "POSC", "Failed to open POSC file",
					  m_posc_filename.c_str(), strerror(-rv));
			// We expect the POSC file creation to always succeed; on failure,
			// we assume it's an internal error and return an EIO.
			return -EIO;
		} else {
			m_log.Log(LogMask::Debug, "POSC",
					  "Temporary POSC file already exists; trying again",
					  m_posc_filename.c_str());
		}
	}
	return -EIO;
}

ssize_t PoscFile::pgWrite(void *buffer, off_t offset, size_t wrlen,
						  uint32_t *csvec, uint64_t opts) {
	if (!m_posc_filename.empty()) {
		m_posc_mtime.store(
			std::chrono::system_clock::now().time_since_epoch().count(),
			std::memory_order_relaxed);
	}
	return wrapDF.pgWrite(buffer, offset, wrlen, csvec, opts);
}

int PoscFile::pgWrite(XrdSfsAio *aioparm, uint64_t opts) {
	if (!m_posc_filename.empty()) {
		m_posc_mtime.store(
			std::chrono::system_clock::now().time_since_epoch().count(),
			std::memory_order_relaxed);
	}
	return wrapDF.pgWrite(aioparm, opts);
}

void PoscFile::RemoveFromList() {
	std::unique_lock lock(m_list_mutex);
	if (m_prev) {
		m_prev->m_next = m_next;
	}
	if (m_next) {
		m_next->m_prev = m_prev;
	}
	if (m_first == this) {
		m_first = m_next;
	}
	m_prev = nullptr;
	m_next = nullptr;
}

void PoscFile::UpdateOpenFiles() {
	auto now = std::chrono::system_clock::now();
	struct timeval now_tv[2];
	gettimeofday(now_tv, nullptr);
	now_tv[1].tv_sec = now_tv[0].tv_sec;
	now_tv[1].tv_usec = now_tv[0].tv_usec;

	std::unique_lock lock(m_list_mutex);
	for (PoscFile *file = m_first; file; file = file->m_next) {
		if (file->m_posc_filename.empty()) {
			continue;
		}

		auto last_update = std::chrono::system_clock::time_point(
			std::chrono::system_clock::duration(
				file->m_posc_mtime.load(std::memory_order_relaxed)));
		if (now - last_update > m_posc_file_update) {
			file->m_posc_mtime.store(
				std::chrono::system_clock::now().time_since_epoch().count(),
				std::memory_order_relaxed);

			if (file->wrapDF.Fctl(Fctl_utimes, sizeof(now_tv),
								  reinterpret_cast<const char *>(now_tv),
								  nullptr) != 0) {
				file->m_log.Log(LogMask::Error, "POSC",
								"Failed to update POSC file mtime",
								file->m_posc_filename.c_str(), strerror(errno));
			} else {
				file->m_log.Log(LogMask::Debug, "POSC",
								"Updated POSC file mode",
								file->m_posc_filename.c_str());
			}
		}
	}
}

ssize_t PoscFile::Write(const void *buffer, off_t offset, size_t size) {
	if (!m_posc_filename.empty()) {
		m_posc_mtime.store(
			std::chrono::system_clock::now().time_since_epoch().count(),
			std::memory_order_relaxed);
	}

	return wrapDF.Write(buffer, offset, size);
}

int PoscFile::Write(XrdSfsAio *aiop) {
	if (!m_posc_filename.empty()) {
		m_posc_mtime.store(
			std::chrono::system_clock::now().time_since_epoch().count(),
			std::memory_order_relaxed);
	}

	return wrapDF.Write(aiop);
}

extern "C" {

XrdVERSIONINFO(XrdOssAddStorageSystem2, Posc);

XrdOss *XrdOssAddStorageSystem2(XrdOss *curr_oss, XrdSysLogger *logger,
								const char *config_fn, const char *parms,
								XrdOucEnv *envP) {

	std::unique_ptr<XrdSysError> log(new XrdSysError(logger, "posc_"));
	try {
		return new PoscFileSystem(curr_oss, std::move(log), config_fn, envP);
	} catch (std::runtime_error &re) {
		XrdSysError tmp_log(logger, "posc_");
		tmp_log.Emsg("Initialize",
					 "Encountered a runtime failure when initializing the "
					 "filter filesystem:",
					 re.what());
		return nullptr;
	}
}
}
