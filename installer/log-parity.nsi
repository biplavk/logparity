; Log-Parity Windows installer (per-user, no administrator rights needed)
Unicode true
!ifndef VERSION
  !define VERSION "0.2.0"
!endif
!define APPNAME "Log-Parity"
!define UNKEY "Software\Microsoft\Windows\CurrentVersion\Uninstall\Log-Parity"

!include "MUI2.nsh"
!include "LogicLib.nsh"
!include "StrFunc.nsh"
!include "WinMessages.nsh"
${StrStr}
${UnStrStr}

Name "${APPNAME} ${VERSION}"
OutFile "log-parity-setup.exe"
InstallDir "$LOCALAPPDATA\Programs\Log-Parity"
InstallDirRegKey HKCU "Software\Log-Parity" "InstallDir"
RequestExecutionLevel user
SetCompressor /SOLID lzma
BrandingText "Log-Parity ${VERSION}"

VIProductVersion "${VERSION}.0"
VIAddVersionKey "ProductName" "${APPNAME}"
VIAddVersionKey "FileDescription" "${APPNAME} installer"
VIAddVersionKey "FileVersion" "${VERSION}"
VIAddVersionKey "LegalCopyright" "Experimental prototype"

!define MUI_ABORTWARNING
!define MUI_WELCOMEPAGE_TEXT "This wizard installs Log-Parity, a command-line tool for erasure-coded log storage.$\r$\n$\r$\nIt installs for your user account only. No administrator rights are needed.$\r$\n$\r$\nThis is an experimental prototype. Use test logs only."
!define MUI_FINISHPAGE_TEXT "Log-Parity is installed.$\r$\n$\r$\nOpen a NEW Command Prompt and type:$\r$\n$\r$\n    log-parity$\r$\n$\r$\nto see the commands. The Start Menu also has a ready-to-use prompt."

!insertmacro MUI_PAGE_WELCOME
!insertmacro MUI_PAGE_COMPONENTS
!insertmacro MUI_PAGE_DIRECTORY
!insertmacro MUI_PAGE_INSTFILES
!insertmacro MUI_PAGE_FINISH
!insertmacro MUI_UNPAGE_CONFIRM
!insertmacro MUI_UNPAGE_INSTFILES
!insertmacro MUI_LANGUAGE "English"

Section "Log-Parity (required)" SecMain
  SectionIn RO
  SetOutPath "$INSTDIR"
  File "log-parity.exe"
  WriteUninstaller "$INSTDIR\uninstall.exe"
  WriteRegStr HKCU "Software\Log-Parity" "InstallDir" "$INSTDIR"
  WriteRegStr HKCU "${UNKEY}" "DisplayName" "${APPNAME}"
  WriteRegStr HKCU "${UNKEY}" "DisplayVersion" "${VERSION}"
  WriteRegStr HKCU "${UNKEY}" "Publisher" "Log-Parity"
  WriteRegStr HKCU "${UNKEY}" "InstallLocation" "$INSTDIR"
  WriteRegStr HKCU "${UNKEY}" "UninstallString" '"$INSTDIR\uninstall.exe"'
  WriteRegStr HKCU "${UNKEY}" "QuietUninstallString" '"$INSTDIR\uninstall.exe" /S'
  WriteRegDWORD HKCU "${UNKEY}" "NoModify" 1
  WriteRegDWORD HKCU "${UNKEY}" "NoRepair" 1
SectionEnd

Section "Add to PATH (use 'log-parity' from any Command Prompt)" SecPath
  ReadRegStr $0 HKCU "Environment" "Path"
  StrLen $R9 $0
  ${If} $R9 > 900
    ; NSIS reads registry strings only up to 1024 characters; editing a very long
    ; PATH could silently cut it short, so leave it alone.
    MessageBox MB_OK|MB_ICONINFORMATION "Your user PATH is very long, so the installer did not change it.$\r$\n$\r$\nUse the Start Menu entry 'Log-Parity Command Prompt', or add this folder to PATH yourself:$\r$\n$INSTDIR" /SD IDOK
    Goto pathdone
  ${EndIf}
  ${If} $0 == ""
    StrCpy $1 "$INSTDIR"
  ${Else}
    ${StrStr} $2 ";$0;" ";$INSTDIR;"
    ${If} $2 == ""
      StrCpy $1 "$0;$INSTDIR"
    ${Else}
      StrCpy $1 "$0"
    ${EndIf}
  ${EndIf}
  WriteRegExpandStr HKCU "Environment" "Path" "$1"
  SendMessage ${HWND_BROADCAST} ${WM_WININICHANGE} 0 "STR:Environment" /TIMEOUT=5000
  pathdone:
SectionEnd

Section "Start Menu shortcuts" SecMenu
  CreateDirectory "$SMPROGRAMS\Log-Parity"
  CreateShortcut "$SMPROGRAMS\Log-Parity\Log-Parity Command Prompt.lnk" "$SYSDIR\cmd.exe" '/k set "PATH=$INSTDIR;%PATH%"' "$SYSDIR\cmd.exe" 0 SW_SHOWNORMAL "" "Command Prompt with log-parity ready"
  CreateShortcut "$SMPROGRAMS\Log-Parity\Uninstall Log-Parity.lnk" "$INSTDIR\uninstall.exe"
SectionEnd

!insertmacro MUI_FUNCTION_DESCRIPTION_BEGIN
  !insertmacro MUI_DESCRIPTION_TEXT ${SecMain} "The log-parity program."
  !insertmacro MUI_DESCRIPTION_TEXT ${SecPath} "Adds the install folder to your user PATH so you can type log-parity anywhere. Open a new Command Prompt afterwards."
  !insertmacro MUI_DESCRIPTION_TEXT ${SecMenu} "A Start Menu entry that opens a Command Prompt with log-parity ready."
!insertmacro MUI_FUNCTION_DESCRIPTION_END

Section "Uninstall"
  ; remove our folder from the user PATH, leaving everything else alone
  ReadRegStr $0 HKCU "Environment" "Path"
  StrLen $R9 $0
  ${If} $R9 > 900
    ; too long to edit safely (see installer); leave PATH untouched
    Goto skippath
  ${EndIf}
  ${If} $0 != ""
    StrCpy $1 ";$0;"
    StrCpy $3 ""
    ${UnStrStr} $2 $1 ";$INSTDIR;"
    ${If} $2 != ""
      StrLen $4 ";$INSTDIR;"
      StrLen $5 $1
      StrLen $6 $2
      IntOp $7 $5 - $6          ; chars before the match
      StrCpy $8 $1 $7           ; text before
      StrCpy $9 $2 "" $4        ; text after
      StrCpy $1 "$8;$9"
      ; trim the wrapping semicolons added above
      StrCpy $R0 $1 1
      ${If} $R0 == ";"
        StrCpy $1 $1 "" 1
      ${EndIf}
      StrLen $R1 $1
      IntOp $R1 $R1 - 1
      StrCpy $R0 $1 1 $R1
      ${If} $R0 == ";"
        StrCpy $1 $1 $R1
      ${EndIf}
      ${If} $1 == ""
        DeleteRegValue HKCU "Environment" "Path"
      ${Else}
        WriteRegExpandStr HKCU "Environment" "Path" "$1"
      ${EndIf}
      SendMessage ${HWND_BROADCAST} ${WM_WININICHANGE} 0 "STR:Environment" /TIMEOUT=5000
    ${EndIf}
  ${EndIf}

  skippath:
  Delete "$SMPROGRAMS\Log-Parity\Log-Parity Command Prompt.lnk"
  Delete "$SMPROGRAMS\Log-Parity\Uninstall Log-Parity.lnk"
  RMDir "$SMPROGRAMS\Log-Parity"
  Delete "$INSTDIR\log-parity.exe"
  Delete "$INSTDIR\uninstall.exe"
  RMDir "$INSTDIR"
  DeleteRegKey HKCU "${UNKEY}"
  DeleteRegKey HKCU "Software\Log-Parity"
SectionEnd
