{{- define "dpumesh.controller" -}}
https://dpumesh-controller.{{ .Release.Namespace }}.svc:8080
{{- end -}}

{{/* Gets and renews the certificate of a host's or a DPU's programs. It starts before them and
     keeps running beside them. Takes the chart's root as .root, and .image and .file. */}}
{{- define "dpumesh.certificateContainer" -}}
name: certificate
image: {{ .image }}
imagePullPolicy: Never
restartPolicy: Always
command:
- python3
- /opt/dpumesh/control/certificate_client.py
- --controller={{ include "dpumesh.controller" .root }}
- --ca=/ca/ca.crt
- --token-file=/token/token
- --output=/certificate/{{ .file }}
startupProbe:
  exec: {command: [test, -s, /certificate/{{ .file }}]}
  periodSeconds: 1
  failureThreshold: 600
volumeMounts:
- {name: ca, mountPath: /ca}
- {name: controller-token, mountPath: /token}
- {name: certificate, mountPath: /certificate}
{{- end -}}

{{- define "dpumesh.certificateVolumes" -}}
- name: ca
  configMap: {name: dpumesh-public-keys, items: [{key: ca.crt, path: ca.crt}]}
- name: controller-token
  projected:
    sources:
    - serviceAccountToken: {path: token, audience: dpumesh-controller, expirationSeconds: 600}
- name: certificate
  emptyDir: {medium: Memory}
{{- end -}}
