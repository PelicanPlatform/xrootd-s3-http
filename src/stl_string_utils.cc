/***************************************************************
 *
 * Copyright (C) 2024, HTCondor Team, UW-Madison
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

#include "stl_string_utils.hh"

#include <algorithm>
#include <cassert>
#include <cstdio>
#include <ctime>
#include <filesystem>
#include <string>

#include <stdarg.h>

std::string substring(const std::string &str, size_t left, size_t right) {
	if (right == std::string::npos) {
		return str.substr(left);
	} else {
		return str.substr(left, right - left);
	}
}

void trim(std::string &str) {
	if (str.empty()) {
		return;
	}
	unsigned begin = 0;
	while (begin < str.length() && isspace(str[begin])) {
		++begin;
	}

	int end = (int)str.length() - 1;
	while (end >= 0 && isspace(str[end])) {
		--end;
	}

	if (begin != 0 || end != (int)(str.length()) - 1) {
		str = str.substr(begin, (end - begin) + 1);
	}
}

void toLower(std::string &str) {
	std::transform(str.begin(), str.end(), str.begin(), ::tolower);
}

int vformatstr_impl(std::string &s, bool concat, const char *format,
					va_list pargs) {
	char fixbuf[512];
	const int fixlen = sizeof(fixbuf) / sizeof(fixbuf[0]);
	int n;

#if !defined(va_copy)
	n = vsnprintf(fixbuf, fixlen, format, pargs);
#else
	va_list args;
	va_copy(args, pargs);
	n = vsnprintf(fixbuf, fixlen, format, args);
	va_end(args);
#endif

	// In this case, fixed buffer was sufficient so we're done.
	// Return number of chars written.
	if (n < fixlen) {
		if (concat) {
			s.append(fixbuf, n);
		} else {
			s.assign(fixbuf, n);
		}
		return n;
	}

	// Otherwise, the fixed buffer was not large enough, but return from
	// vsnprintf() tells us how much memory we need now.
	n += 1;
	char *varbuf = NULL;
	// Handle 'new' behavior mode of returning NULL or throwing exception
	try {
		varbuf = new char[n];
	} catch (...) {
		varbuf = NULL;
	}
	// if (NULL == varbuf) { EXCEPT("Failed to allocate char buffer of %d
	// chars", n); }
	assert(NULL == varbuf);

	// re-print, using buffer of sufficient size
#if !defined(va_copy)
	int nn = vsnprintf(varbuf, n, format, pargs);
#else
	va_copy(args, pargs);
	int nn = vsnprintf(varbuf, n, format, args);
	va_end(args);
#endif

	// Sanity check.  This ought not to happen.  Ever.
	// if (nn >= n) EXCEPT("Insufficient buffer size (%d) for printing %d
	// chars", n, nn);
	assert(nn >= n);

	// safe to do string assignment
	if (concat) {
		s.append(varbuf, nn);
	} else {
		s.assign(varbuf, nn);
	}

	// clean up our allocated buffer
	delete[] varbuf;

	// return number of chars written
	return nn;
}

int vformatstr(std::string &s, const char *format, va_list pargs) {
	return vformatstr_impl(s, false, format, pargs);
}

int vformatstr_cat(std::string &s, const char *format, va_list pargs) {
	return vformatstr_impl(s, true, format, pargs);
}

int formatstr(std::string &s, const char *format, ...) {
	va_list args;
	va_start(args, format);
	int r = vformatstr_impl(s, false, format, args);
	va_end(args);
	return r;
}

int formatstr_cat(std::string &s, const char *format, ...) {
	va_list args;
	va_start(args, format);
	int r = vformatstr_impl(s, true, format, args);
	va_end(args);
	return r;
}

std::string urlquote(const std::string input) {
	std::string output;
	output.reserve(3 * input.size());
	for (char val : input) {
		if ((val >= 48 && val <= 57) ||	 // Digits 0-9
			(val >= 65 && val <= 90) ||	 // Uppercase A-Z
			(val >= 97 && val <= 122) || // Lowercase a-z
			(val == 95 || val == 46 || val == 45 || val == 126 ||
			 val == 47)) // '_.-~/'
		{
			output += val;
		} else {
			char buf[4];
			snprintf(buf, sizeof(buf), "%%%02X",
					 static_cast<unsigned char>(val));
			output += buf;
		}
	}
	return output;
}

static int hexval(char c) {
	if (c >= '0' && c <= '9')
		return c - '0';
	if (c >= 'A' && c <= 'F')
		return c - 'A' + 10;
	if (c >= 'a' && c <= 'f')
		return c - 'a' + 10;
	return -1;
}

std::string urlunquote(const std::string &input) {
	std::string output;
	output.reserve(input.size());
	for (size_t i = 0; i < input.size(); ++i) {
		if (input[i] == '%' && i + 2 < input.size()) {
			int hi = hexval(input[i + 1]);
			int lo = hexval(input[i + 2]);
			if (hi >= 0 && lo >= 0) {
				output += static_cast<char>((hi << 4) | lo);
				i += 2;
				continue;
			}
		}
		output += input[i];
	}
	return output;
}

void trimslashes(std::string &path) {
	if (path.empty()) {
		return;
	}
	size_t begin = 0;
	while (begin < path.length() && (path[begin] == '/')) {
		++begin;
	}

	auto end = path.length() - 1;
	while (end >= 0 && end >= begin && (path[end] == '/')) {
		--end;
	}

	if (begin != 0 || end != (path.length()) - 1) {
		path = path.substr(begin, (end - begin) + 1);
	}
}

// Ensures that path is of the form /storagePrefix/object and returns
// the resulting object value.  The storagePrefix does not necessarily begin
// with '/'
//
// Examples:
// /foo/bar, /foo/bar/baz -> baz
// storage.com/foo, /storage.com/foo/bar -> bar
// /baz, /foo/bar -> error
int parse_path(const std::string &storagePrefixStr, const char *pathStr,
			   std::string &object) {
	const std::filesystem::path storagePath(pathStr);
	const std::filesystem::path storagePrefix(storagePrefixStr);

	auto prefixComponents = storagePrefix.begin();
	auto pathComponents = storagePath.begin();

	std::filesystem::path full;
	std::filesystem::path prefix;

	pathComponents++;
	if (!storagePrefixStr.empty() && storagePrefixStr[0] == '/') {
		prefixComponents++;
	}

	while (prefixComponents != storagePrefix.end() &&
		   pathComponents != storagePath.end() &&
		   *prefixComponents == *pathComponents) {
		full /= *prefixComponents++;
		prefix /= *pathComponents++;
	}

	// Check that nothing diverged before reaching end of service name
	if (prefixComponents != storagePrefix.end()) {
		return -ENOENT;
	}

	std::filesystem::path obj_path;
	while (pathComponents != storagePath.end()) {
		obj_path /= *pathComponents++;
	}

	object = obj_path.string();
	return 0;
}

bool parseHttpDate(const std::string &value, time_t &result) {
	struct tm t = {};
	const char *eos = strptime(value.c_str(), "%a, %d %b %Y %T GMT", &t);
	if (eos != value.c_str() + value.size()) {
		return false;
	}
	auto epoch = timegm(&t);
	if (epoch == -1) {
		return false;
	}
	result = epoch;
	return true;
}
