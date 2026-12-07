#include "StdAfx.h"
#include "SocketResult.h"

const char* SocketResultToString(int errorCode)
{
	const char* result = nullptr;
	if (errorCode > 10004)
	{
		switch (errorCode)
		{
		case 10009:
			result = "WSAEBADF - Bad file descriptor";
			break;
		case 10013:
			result = "WSAEACCES - Permission denied";
			break;
		case 10014:
			result = "WSAEFAULT - Bad address";
			break;
		case 10022:
			result = "WSAEINVAL - Invalid argument";
			break;
		case 10024:
			result = "WSAEMFILE - File descriptor value too large";
			break;
		case 10035:
			result = "WSAEWOULDBLOCK - Operation would block";
			break;
		case 10036:
			result = "WSAEINPROGRESS - Operation in progress";
			break;
		case 10037:
			result = "WSAEALREADY - Connection already in progress";
			break;
		case 10038:
			result = "WSAENOTSOCK - Not a socket";
			break;
		case 10039:
			result = "WSAEDESTADDRREQ - Destination address required";
			break;
		case 10040:
			result = "WSAEMSGSIZE - Message too large";
			break;
		case 10041:
			result = "WSAEPROTOTYPE - Protocol wrong type for socket";
			break;
		case 10042:
			result = "WSAENOPROTOOPT - Protocol not available";
			break;
		case 10043:
			result = "WSAEPROTONOSUPPORT - Protocol not supported";
			break;
		case 10045:
			result = "WSAEOPNOTSUPP - Operation not supported on socket";
			break;
		case 10047:
			result = "WSAEAFNOSUPPORT - Address family not supported";
			break;
		case 10048:
			result = "WSAEADDRINUSE - Address in use";
			break;
		case 10049:
			result = "WSAEADDRNOTAVAIL - Address not available";
			break;
		case 10050:
			result = "WSAENETDOWN - Network is down";
			break;
		case 10051:
			result = "WSAENETUNREACH - Network unreachable";
			break;
		case 10052:
			result = "WSAENETRESET - Connection aborted by network. This may be due to a reset of the network interface itself. For a datagram socket it may mean that the time to live has expired";
			break;
		case 10053:
			result = "WSAECONNABORTED - Connection aborted";
			break;
		case 10054:
			result = "WSAECONNRESET - Connection reset by remote host";
			break;
		case 10055:
			result = "WSAENOBUFS - No buffer space available";
			break;
		case 10056:
			result = "WSAEISCONN - Socket is connected";
			break;
		case 10057:
			result = "WSAENOTCONN - The socket is not connected";
			break;
		case 10058:
			result = "WSAESHUTDOWN - Cannot send after socket shutdown";
			break;
		case 10059:
			result = "WSAETOOMANYREFS - Too many references to some kernel object";
			break;
		case 10060:
			result = "WSAETIMEDOUT - Connection timed out";
			break;
		case 10061:
			result = "WSAECONNREFUSED - Connection refused";
			break;
		case 10062:
			result = "WSAELOOP - Too many levels of symbolic links";
			break;
		case 10063:
			result = "WSAENAMETOOLONG - Filename too long";
			break;
		case 10064:
			result = "WSAEHOSTDOWN - A socket operation failed because the destination host is down";
			break;
		case 10065:
			result = "WSAEHOSTUNREACH - Host is unreachable";
			break;
		case 10066:
			result = "WSAENOTEMPTY - Directory not empty";
			break;
		case 10067:
			result = "WSAEPROCLIM - Too many processes";
			break;
		case 10068:
			result = "WSAEUSERS - User quota exceeded";
			break;
		case 10069:
			result = "WSAEDQUOT - Disk quota exceeded";
			break;
		case 10070:
			result = "WSAESTALE - Stale file handle reference";
			break;
		case 10071:
			result = "WSAEREMOTE - The item is not available locally";
			break;
		default:
			CRY_ASSERT_MESSAGE(false, "Unknown error code %d. Please add to the above switch statement", errorCode);
			result = "Unknown";
			break;
		}
	}
	else if (errorCode == 10004)
	{
		return "WSAEINTR - Interrupted function";
	}
	else
	{
		switch (errorCode)
		{
		case 0:
			result = "S_OK - Success";
			break;
		case 1:
			result = "EPERM - Operation not permitted";
			break;
		case 2:
			result = "ENOENT - No such file or directory";
			break;
		case 3:
			result = "ESRCH - No such process";
			break;
		case 4:
			result = "EINTR - Interrupted function";
			break;
		case 5:
			result = "EIO - I/O error";
			break;
		case 6:
			result = "ENXIO - No such device or address";
			break;
		case 7:
			result = "E2BIG - Argument list too long";
			break;
		case 8:
			result = "ENOEXEC - Executable file format error";
			break;
		case 9:
			result = "EBADF - Bad file descriptor";
			break;
		case 10:
			result = "ECHILD - No child processes";
			break;
		case 11:
			result = "EAGAIN - Resource unavailable, try again";
			break;
		case 12:
			result = "ENOMEM - Not enough space";
			break;
		case 13:
			result = "EACCES - Permission denied";
			break;
		case 14:
			result = "EFAULT - Bad address";
			break;
		case 16:
			result = "EBUSY - Device or resource busy";
			break;
		case 17:
			result = "EEXIST - File exists";
			break;
		case 18:
			result = "EXDEV - Cross-device link";
			break;
		case 19:
			result = "ENODEV - No such device";
			break;
		case 20:
			result = "ENOTDIR - Not a directory";
			break;
		case 21:
			result = "EISDIR - Is a directory";
			break;
		case 22:
			result = "EINVAL - Invalid argument";
			break;
		case 23:
			result = "ENFILE - Too many files open in system";
			break;
		case 24:
			result = "EMFILE - File descriptor value too large";
			break;
		case 25:
			result = "ENOTTY - Inappropriate I/O control operation";
			break;
		case 27:
			result = "EFBIG - File too large";
			break;
		case 28:
			result = "ENOSPC - No space left on device";
			break;
		case 29:
			result = "ESPIPE - Invalid seek";
			break;
		case 30:
			result = "EROFS - Read-only file system";
			break;
		case 31:
			result = "EMLINK - Too many links";
			break;
		case 32:
			result = "EPIPE - Broken pipe";
			break;
		case 33:
			result = "EDOM - Mathematics argument out of domain of function";
			break;
		case 34:
			result = "ERANGE - Result too large";
			break;
		case 36:
			result = "EDEADLK - Resource deadlock would occur";
			break;
		case 38:
			result = "ENAMETOOLONG - Filename too long";
			break;
		case 39:
			result = "ENOLCK - No locks available";
			break;
		case 40:
			result = "ENOSYS - Function not supported";
			break;
		case 41:
			result = "ENOTEMPTY - Directory not empty";
			break;
		case 42:
			result = "EILSEQ - Illegal byte sequence";
			break;
		case 100:
			result = "EADDRINUSE - Address in use";
			break;
		case 101:
			result = "EADDRNOTAVAIL - Address not available";
			break;
		case 102:
			result = "EAFNOSUPPORT - Address family not supported";
			break;
		case 103:
			result = "EALREADY - Connection already in progress";
			break;
		case 104:
			result = "EBADMSG - Bad message";
			break;
		case 105:
			result = "ECANCELED - Operation cancelled";
			break;
		case 106:
			result = "ECONNABORTED - Connection aborted";
			break;
		case 107:
			result = "ECONNREFUSED - Connection refused";
			break;
		case 108:
			result = "ECONNRESET - Connection reset";
			break;
		case 109:
			result = "EDESTADDRREQ - Destination address required";
			break;
		case 110:
			result = "EHOSTUNREACH - Host is unreachable";
			break;
		case 111:
			result = "EIDRM - Identifier removed";
			break;
		case 112:
			result = "EINPROGRESS - Operation in progress";
			break;
		case 113:
			result = "EISCONN - Socket is connected";
			break;
		case 114:
			result = "ELOOP - Too many levels of symbolic links";
			break;
		case 115:
			result = "EMSGSIZE - Message too large";
			break;
		case 116:
			result = "ENETDOWN - Network is down";
			break;
		case 117:
			result = "ENETRESET - Connection aborted by network";
			break;
		case 118:
			result = "ENETUNREACH - Network unreachable";
			break;
		case 119:
			result = "ENOBUFS - No buffer space available";
			break;
		case 120:
			result = "ENODATA - No message is available on the STREAM head read queue";
			break;
		case 121:
			result = "ENOLINK - Link has been severed";
			break;
		case 122:
			result = "ENOMSG - No message of the desired type";
			break;
		case 123:
			result = "ENOPROTOOPT - Protocol not available";
			break;
		case 124:
			result = "ENOSR - No STREAM resources";
			break;
		case 125:
			result = "ENOSTR - Not a STREAM";
			break;
		case 126:
			result = "ENOTCONN - The socket is not connected";
			break;
		case 127:
			result = "ENOTRECOVERABLE - State not recoverable";
			break;
		case 128:
			result = "ENOTSOCK - Not a socket";
			break;
		case 129:
			result = "ENOTSUP - Not supported";
			break;
		case 130:
			result = "EOPNOTSUPP - Operation not supported on socket";
			break;
		case 132:
			result = "EOVERFLOW - Value too large to be stored in data type";
			break;
		case 133:
			result = "EOWNERDEAD - Previous owner died";
			break;
		case 134:
			result = "EPROTO - Protocol error";
			break;
		case 135:
			result = "EPROTONOSUPPORT - Protocol not supported";
			break;
		case 136:
			result = "EPROTOTYPE - Protocol wrong type for socket";
			break;
		case 137:
			result = "ETIME - Stream ioctl() timeout";
			break;
		case 138:
			result = "ETIMEDOUT - Connection timed out";
			break;
		case 139:
			result = "ETXTBSY - Text file busy";
			break;
		case 140:
			result = "EWOULDBLOCK - Operation would block";
			break;
		default:
			CRY_ASSERT_MESSAGE(false, "Unknown error code %d. Please add to the above switch statement", errorCode);
			result = "Unknown";
			break;
		}
	}
	return result;
}
