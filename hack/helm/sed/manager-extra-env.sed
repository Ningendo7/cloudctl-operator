/^        livenessProbe:$/i\
        {{- if .Values.manager.extraEnv }}\
        env:\
          {{- toYaml .Values.manager.extraEnv | nindent 10 }}\
        {{- end }}
