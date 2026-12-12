#pragma once

#include <cstdint>
#include "Structs/SLoadCostMetrics.h"

#if defined(_WIN32)
#include <bitset>
#include <vector>
#include <Windows.h>
#include <Psapi.h>
#else
#include <cstdio>
#include <sys/resource.h>
#include <unistd.h>
#endif

namespace LoadCostPlatform
{
#if defined(_WIN32)
	inline void ReadMemory(SLoadCostMetrics& metrics)
	{
		PROCESS_MEMORY_COUNTERS counters{};
		MEMORYSTATUSEX memory{};
		memory.dwLength = sizeof(memory);
		if (K32GetProcessMemoryInfo(GetCurrentProcess(), &counters, sizeof(counters)) && GlobalMemoryStatusEx(&memory))
		{
			metrics.workingSet = counters.WorkingSetSize;
			metrics.totalPhysical = memory.ullTotalPhys;
		}
	}

	inline double Seconds(FILETIME time)
	{
		const uint64_t ticks = (static_cast<uint64_t>(time.dwHighDateTime) << 32) | time.dwLowDateTime;
		return static_cast<double>(ticks) / 10000000.0;
	}

	inline bool ReadCpu(SLoadCostMetrics& metrics)
	{
		FILETIME creation, exitTime, kernel, user;
		if (!GetProcessTimes(GetCurrentProcess(), &creation, &exitTime, &kernel, &user))
		{
			return false;
		}
		metrics.userSeconds = Seconds(user);
		metrics.kernelSeconds = Seconds(kernel);
		return true;
	}

	inline float CountLogicalProcessors()
	{
		DWORD bytes = 0;
		GetLogicalProcessorInformation(nullptr, &bytes);
		if (bytes == 0)
		{
			return 0.0f;
		}
		std::vector<SYSTEM_LOGICAL_PROCESSOR_INFORMATION> entries(bytes / sizeof(SYSTEM_LOGICAL_PROCESSOR_INFORMATION));
		if (!GetLogicalProcessorInformation(entries.data(), &bytes))
		{
			return 0.0f;
		}

		size_t processors = 0;
		for (const SYSTEM_LOGICAL_PROCESSOR_INFORMATION& entry : entries)
		{
			if (entry.Relationship == RelationProcessorCore)
			{
				processors += std::bitset<sizeof(ULONG_PTR) * 8>(entry.ProcessorMask).count();
			}
		}
		return static_cast<float>(processors);
	}

	inline float LogicalProcessors()
	{
		static const float processors = CountLogicalProcessors();
		return processors;
	}
#else
	inline void ReadMemory(SLoadCostMetrics& metrics)
	{
		std::FILE* statm = std::fopen("/proc/self/statm", "r");
		if (!statm)
		{
			return;
		}
		unsigned long residentPages = 0;
		const int fields = std::fscanf(statm, "%*s %lu", &residentPages);
		std::fclose(statm);
		const long pageSize = sysconf(_SC_PAGESIZE);
		const long physicalPages = sysconf(_SC_PHYS_PAGES);
		if (fields == 1 && pageSize > 0 && physicalPages > 0)
		{
			metrics.workingSet = static_cast<uint64_t>(residentPages) * pageSize;
			metrics.totalPhysical = static_cast<uint64_t>(physicalPages) * pageSize;
		}
	}

	inline bool ReadCpu(SLoadCostMetrics& metrics)
	{
		rusage usage{};
		if (getrusage(RUSAGE_SELF, &usage) != 0)
		{
			return false;
		}
		metrics.userSeconds = static_cast<double>(usage.ru_utime.tv_sec) + usage.ru_utime.tv_usec / 1000000.0;
		metrics.kernelSeconds = static_cast<double>(usage.ru_stime.tv_sec) + usage.ru_stime.tv_usec / 1000000.0;
		return true;
	}

	inline float LogicalProcessors()
	{
		const long online = sysconf(_SC_NPROCESSORS_ONLN);
		return online > 0 ? static_cast<float>(online) : 0.0f;
	}
#endif
}
