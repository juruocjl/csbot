' launch-hidden.vbs - start a command with no visible console window.
'
' Why: PowerShell / node / python / PostgreSQL all flash a console window when a
' scheduled task starts them. Running them through WScript.Shell.Run with a window
' style of 0 (SW_HIDE) and WaitOnReturn = False keeps the desktop quiet.
'
' Usage (scheduled task or cmd):
'   wscript.exe //B //Nologo launch-hidden.vbs "C:\path\program.exe" "arg1" "arg2"
'
' Calling convention shared with the *.ps1 scripts in this directory:
'   * Argument 0 is the executable (or command) that should be started; the rest
'     are its arguments, passed through verbatim and in order.
'   * Callers must NOT pre-quote arguments for this script. WScript receives
'     already-tokenised arguments (a path with spaces is one argument, without
'     surrounding quotes). This script re-quotes every token when it builds the
'     child command line, so `"a b" c` reaches the child as two arguments ["a b",
'     "c"] after CreateProcess parses it again.
'   * register-tasks.ps1 therefore writes the scheduled-task argument string with
'     every single token wrapped in double quotes. Windows removes those quotes
'     before WScript sees them, and this script adds exactly one pair back per
'     argument - no double quoting.
'   * A literal double quote inside an argument is escaped with the standard
'     Windows (CommandLineToArgvW) backslash rules, so the child receives it
'     unchanged.
'
' With no arguments at all the script exits immediately and runs nothing.
' It never writes logs and never touches credentials.

Option Explicit

Dim shell
Dim index
Dim commandLine

If WScript.Arguments.Count = 0 Then
    WScript.Quit 0
End If

Set shell = CreateObject("WScript.Shell")

commandLine = QuoteArgument(WScript.Arguments(0))
For index = 1 To WScript.Arguments.Count - 1
    commandLine = commandLine & " " & QuoteArgument(WScript.Arguments(index))
Next

' 0 = hidden window, False = do not wait for the child process to finish.
shell.Run commandLine, 0, False

Set shell = Nothing
WScript.Quit 0

' Wrap one argument in double quotes, escaping backslashes that precede a quote
' and any trailing backslashes, following the Windows command-line rules.
Function QuoteArgument(ByVal value)
    Dim result
    Dim position
    Dim character
    Dim pendingBackslashes

    result = Chr(34)
    pendingBackslashes = 0

    For position = 1 To Len(value)
        character = Mid(value, position, 1)
        If character = "\" Then
            pendingBackslashes = pendingBackslashes + 1
        ElseIf character = Chr(34) Then
            result = result & String(pendingBackslashes * 2 + 1, "\") & Chr(34)
            pendingBackslashes = 0
        Else
            If pendingBackslashes > 0 Then
                result = result & String(pendingBackslashes, "\")
                pendingBackslashes = 0
            End If
            result = result & character
        End If
    Next

    If pendingBackslashes > 0 Then
        result = result & String(pendingBackslashes * 2, "\")
    End If

    QuoteArgument = result & Chr(34)
End Function
