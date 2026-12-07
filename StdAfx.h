#pragma once

#include <CryCore/Project/CryModuleDefs.h>
#define eCryModule eCryM_Network
#define __G_CURRENT_ENGINE_MODULE__ EStarEngineModule::CryNetwork

#ifndef CRYNETWORK_EXPORTS
#define CRYNETWORK_EXPORTS
#endif

#include <CryCore/Platform/platform.h>
#include <CryCore/Assert/CryAssert.h>
#include <CryCore/Memory/CigMemory.h>
#include <CryCore/Memory/TempAllocator.h>
#include <CryCore/String/CryString.h>
#include <CryCore/String/CryFixedString.h>
#include <CryCore/Containers/CryFixedArray.h>
#include <CryCore/Function/CigFunction.h>
#include <CryCore/Function/CigFixedSizeFunction.h>
#include <CrySystem/ISystem.h>
#include <CrySystem/IConsole.h>
#include <CrySystem/ILog.h>
#include <CrySystem/ITimer.h>
#include <CrySystem/TimeValue.h>
#include <CrySystem/Profiling/CigProfile.h>
#include <CrySystem/Trace/CigTrace.h>
#include <CryThreading/CryThread.h>
#include <CryThreading/CigRWLock.h>
#include <CryThreading/CigCriticalSection.h>
#include <CryNetwork/INetwork.h>
#include <CryEntitySystem/IEntitySystem.h>

#include <EASTL/deque.h>
#include <EASTL/map.h>
#include <EASTL/span.h>
#include <EASTL/string_view.h>
#include <EASTL/vector.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <memory>
#include <unordered_map>
#include <vector>

#include "Config.h"
