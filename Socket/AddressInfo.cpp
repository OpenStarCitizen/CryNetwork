#include "StdAfx.h"
#include "AddressInfo.h"
#include <cstdlib>

const char* AddressInfoErrorToString(int errorCode)
{
	if (errorCode <= 10093)
	{
		switch (errorCode)
		{
		case 10093:
			return "WSANOTINITIALISED - A successful WSAStartup call must occur before using this function";
		case 0:
			return "0 - Success";
		case 8:
			return "EAI_MEMORY - A memory allocation failure occurred";
		case 10022:
			return "EAI_BADFLAGS - An invalid value was provided for the ai_flags member of the hints parameter";
		case 10044:
			return "EAI_SOCKTYPE - The ai_socktype member of the hints parameter is not supported";
		case 10047:
			return "EAI_FAMILY - The ai_family member of the hints parameter is not supported";
		default:
			break;
		}
		CRY_ASSERT_MESSAGE(false, "Unknown error code %d. Please add to the above switch statement", errorCode);
		return "Unknown";
	}

	if (errorCode == 10109)
	{
		return "EAI_SERVICE - The service name parameter is not supported for the specified ai_socktype member of the hints parameter";
	}
	if (errorCode == 11001)
	{
		return "EAI_NONAME - The node or service is not known, or both node and service are NULL, or AI_NUMERICSERV was specified in ai_flags member of the hints parameter and service was not a numeric port-number string";
	}
	if (errorCode == 11002)
	{
		return "EAI_AGAIN - A temporary failure in name resolution occurred";
	}
	if (errorCode == 11003)
	{
		return "EAI_FAIL - A nonrecoverable failure in name resolution occurred";
	}
	if (errorCode != 11004)
	{
		CRY_ASSERT_MESSAGE(false, "Unknown error code %d. Please add to the above switch statement", errorCode);
		return "Unknown";
	}

	return "WSANO_DATA - The requested name is valid, but no data of the requested type was found";
}

const char* AddressInfoErrorToString(EAddressInfoError errorCode)
{
	return AddressInfoErrorToString(static_cast<int>(errorCode));
}

TAddressInfoResult AddressInfoFromName(const eastl::basic_string_view<char>& name)
{
	CIG_FUNCTION_PROFILER(PROFILE_NETWORK);

	CryStringT<char> host(name);
	CryStringT<char> scheme;
	const size_t schemePos = host.find("://", 0);
	if (schemePos != CryStringT<char>::npos)
	{
		scheme = host.substr(0, schemePos);
		host.erase(0, schemePos + 3);
	}

	const size_t openBracketPos = host.find('[', 0);
	const size_t closeBracketPos = host.find_last_of(']');
	const size_t colonPos = host.find_last_of(':');
	CryStringT<char> portStr;
	if (colonPos != CryStringT<char>::npos && (colonPos > closeBracketPos || closeBracketPos == CryStringT<char>::npos))
	{
		portStr = host.substr(colonPos + 1);
		host.erase(colonPos);
	}

	if (openBracketPos != CryStringT<char>::npos && closeBracketPos != CryStringT<char>::npos && openBracketPos < closeBracketPos)
	{
		host = host.substr(openBracketPos + 1, closeBracketPos - openBracketPos - 1);
	}

	if (host.empty())
	{
		return TAddressInfoResult::MakeFailure(static_cast<EAddressInfoError>(WSAHOST_NOT_FOUND));
	}

	if (host.compareNoCase("<null>") == 0)
	{
		SAddressInfo info;
		info.m_canonicalName = "<null>";
		info.m_addresses.emplace_back();
		return TAddressInfoResult::MakeSuccess(std::move(info));
	}

	if (host.compareNoCase("<local>") == 0)
	{
		uint16_t localPort = 0;
		if (!portStr.empty())
		{
			char* endPtr = nullptr;
			const long parsedPort = std::strtol(portStr.c_str(), &endPtr, 0);
			if (parsedPort < 0 || parsedPort > 0xFFFF || (endPtr != nullptr && *endPtr != '\0'))
			{
				CIG_TRACE_LOG(
					eSeverity_Warning,
					{ eTT_Network, eTT_Config },
					"Address Resolver Local Port Invalid",
					"Invalid local address port $$",
					cigTraceFld_text<cigTraceFldDef_Text>(portStr.c_str()));
				return TAddressInfoResult::MakeFailure(static_cast<EAddressInfoError>(WSAHOST_NOT_FOUND));
			}
			localPort = static_cast<uint16_t>(parsedPort);
		}

		SAddressInfo info;
		info.m_canonicalName = "<local>";
		info.m_addresses.emplace_back(localPort);
		return TAddressInfoResult::MakeSuccess(std::move(info));
	}

	const char* serviceName = portStr.empty() ? (scheme.empty() ? nullptr : scheme.c_str()) : portStr.c_str();

	ADDRINFOA hints{};
	hints.ai_flags = AI_CANONNAME;
	hints.ai_socktype = SOCK_DGRAM;
	PADDRINFOA pResult = nullptr;
	const INT gaiResult = getaddrinfo(host.c_str(), serviceName, &hints, &pResult);
	if (gaiResult != 0)
	{
		if (gaiResult == 8 || gaiResult == 10109 || gaiResult == 11001 || gaiResult == 11002 || gaiResult == 11004)
		{
			CIG_TRACE_LOG(
				eSeverity_Error,
				{ eTT_Network, eTT_Config },
				"Address Resolver Failure",
				"Failed to resolve address $$ with error code $$ $$",
				cigTraceFld_text<cigTraceFldDef_Address>(name.data()),
				cig_trace::details::SField_long<cigTraceFldDef_ErrorCode>(gaiResult),
				cigTraceFld_text<cigTraceFldDef_Error>(AddressInfoErrorToString(gaiResult)));
		}
		else
		{
			CIG_TRACE_LOG(
				eSeverity_Warning,
				{ eTT_Network, eTT_Config },
				"Address Resolver Error",
				"Failed to resolve address $$ with error code $$ $$",
				cigTraceFld_text<cigTraceFldDef_Address>(name.data()),
				cig_trace::details::SField_long<cigTraceFldDef_ErrorCode>(gaiResult),
				cigTraceFld_text<cigTraceFldDef_Error>(AddressInfoErrorToString(gaiResult)));
		}
		return TAddressInfoResult::MakeFailure(static_cast<EAddressInfoError>(gaiResult));
	}

	CryStringT<char> canonicalName;
	TNetAddressVec addresses;
	for (PADDRINFOA pCur = pResult; pCur != nullptr; pCur = pCur->ai_next)
	{
		if (pCur->ai_canonname != nullptr && canonicalName.empty())
		{
			canonicalName = pCur->ai_canonname;
		}

		const sockaddr* pAddr = pCur->ai_addr;
		if (pAddr->sa_family == AF_INET || pAddr->sa_family == AF_INET6)
		{
			addresses.emplace_back(pAddr);
		}
		else
		{
			CIG_TRACE_LOG(
				eSeverity_Info,
				{ eTT_Network, eTT_Config },
				"Address Resolver Unhandled Type",
				"Unhandled address family in name lookup: $$",
				cig_trace::details::SField_int<cigTraceFldDef_Int>(pAddr->sa_family));
		}
	}

	if (pResult != nullptr)
	{
		freeaddrinfo(pResult);
	}

	if (addresses.empty())
	{
		return TAddressInfoResult::MakeFailure(static_cast<EAddressInfoError>(WSAHOST_NOT_FOUND));
	}

	SAddressInfo info;
	info.m_canonicalName = std::move(canonicalName);
	info.m_addresses = std::move(addresses);
	return TAddressInfoResult::MakeSuccess(std::move(info));
}
