#include "StdAfx.h"
#include "Hostname.h"
#include <Windows.h>

SHostname Hostname()
{
	CIG_FUNCTION_PROFILER(PROFILE_NETWORK);

	SHostname result;
	char buffer[256]{};
	DWORD size = sizeof(buffer);
	const BOOL resultHostname = GetComputerNameExA(ComputerNameDnsHostname, buffer, &size);
	if (resultHostname)
	{
		result.m_hostname = buffer;
	}
	else
	{
		CRY_ASSERT(resultHostname);
	}

	size = sizeof(buffer);
	const BOOL resultFqdn = GetComputerNameExA(ComputerNameDnsFullyQualified, buffer, &size);
	if (resultFqdn)
	{
		result.m_canonicalName = buffer;
	}
	else
	{
		CRY_ASSERT(resultFqdn);
	}

	return result;
}
