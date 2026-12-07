#pragma once

#include "NetAddress.h"
#include "SocketResult.h"
#include <CryCore/CigResult.h>
#include <CryString/CryString.h>
#include <EASTL/string_view.h>

using EAddressInfoError = ESocketResult;

struct SAddressInfo
{
	CryStringT<char> m_canonicalName;
	TNetAddressVec m_addresses;
};

using TAddressInfoResult = CigResult<SAddressInfo, EAddressInfoError>;

const char* AddressInfoErrorToString(int errorCode);
const char* AddressInfoErrorToString(EAddressInfoError errorCode);
TAddressInfoResult AddressInfoFromName(const eastl::basic_string_view<char>& name);
