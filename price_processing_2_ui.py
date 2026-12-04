# -*- coding: utf-8 -*-

################################################################################
## Form generated from reading UI file 'price_processing_2.ui'
##
## Created by: Qt User Interface Compiler version 6.10.2
##
## WARNING! All changes made in this file will be lost when recompiling UI file!
################################################################################

from PySide6.QtCore import (QCoreApplication, QDate, QDateTime, QLocale,
    QMetaObject, QObject, QPoint, QRect,
    QSize, QTime, QUrl, Qt)
from PySide6.QtGui import (QBrush, QColor, QConicalGradient, QCursor,
    QFont, QFontDatabase, QGradient, QIcon,
    QImage, QKeySequence, QLinearGradient, QPainter,
    QPalette, QPixmap, QRadialGradient, QTransform)
from PySide6.QtWidgets import (QAbstractScrollArea, QApplication, QCheckBox, QComboBox,
    QFormLayout, QFrame, QGridLayout, QGroupBox,
    QHBoxLayout, QHeaderView, QLabel, QLineEdit,
    QMainWindow, QMenuBar, QProgressBar, QPushButton,
    QRadioButton, QSizePolicy, QSpacerItem, QSpinBox,
    QStatusBar, QTabWidget, QTableView, QTextBrowser,
    QTimeEdit, QVBoxLayout, QWidget)

class Ui_MainWindow(object):
    def setupUi(self, MainWindow):
        if not MainWindow.objectName():
            MainWindow.setObjectName(u"MainWindow")
        MainWindow.resize(1113, 879)
        self.centralwidget = QWidget(MainWindow)
        self.centralwidget.setObjectName(u"centralwidget")
        self.gridLayout = QGridLayout(self.centralwidget)
        self.gridLayout.setObjectName(u"gridLayout")
        self.tabWidget = QTabWidget(self.centralwidget)
        self.tabWidget.setObjectName(u"tabWidget")
        self.tab_2 = QWidget()
        self.tab_2.setObjectName(u"tab_2")
        self.gridLayout_4 = QGridLayout(self.tab_2)
        self.gridLayout_4.setObjectName(u"gridLayout_4")
        self.gridLayout_3 = QGridLayout()
        self.gridLayout_3.setObjectName(u"gridLayout_3")
        self.horizontalLayout_4 = QHBoxLayout()
        self.horizontalLayout_4.setObjectName(u"horizontalLayout_4")
        self.StartButton_0 = QPushButton(self.tab_2)
        self.StartButton_0.setObjectName(u"StartButton_0")
        font = QFont()
        font.setBold(True)
        self.StartButton_0.setFont(font)
        self.StartButton_0.setStyleSheet(u"")
        icon = QIcon(QIcon.fromTheme(QIcon.ThemeIcon.MediaPlaybackStart))
        self.StartButton_0.setIcon(icon)
        self.StartButton_0.setIconSize(QSize(15, 15))

        self.horizontalLayout_4.addWidget(self.StartButton_0)

        self.PauseCheckBox_0 = QCheckBox(self.tab_2)
        self.PauseCheckBox_0.setObjectName(u"PauseCheckBox_0")
        self.PauseCheckBox_0.setEnabled(False)

        self.horizontalLayout_4.addWidget(self.PauseCheckBox_0)

        self.horizontalSpacer_7 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_4.addItem(self.horizontalSpacer_7)

        self.ToMailFilesDirButton_0 = QPushButton(self.tab_2)
        self.ToMailFilesDirButton_0.setObjectName(u"ToMailFilesDirButton_0")
        icon1 = QIcon(QIcon.fromTheme(QIcon.ThemeIcon.FolderOpen))
        self.ToMailFilesDirButton_0.setIcon(icon1)
        self.ToMailFilesDirButton_0.setIconSize(QSize(15, 15))

        self.horizontalLayout_4.addWidget(self.ToMailFilesDirButton_0)


        self.gridLayout_3.addLayout(self.horizontalLayout_4, 0, 0, 1, 1)

        self.TableLabel_0 = QLabel(self.tab_2)
        self.TableLabel_0.setObjectName(u"TableLabel_0")
        font1 = QFont()
        font1.setPointSize(10)
        font1.setBold(True)
        self.TableLabel_0.setFont(font1)
        self.TableLabel_0.setAlignment(Qt.AlignmentFlag.AlignLeading|Qt.AlignmentFlag.AlignLeft|Qt.AlignmentFlag.AlignVCenter)

        self.gridLayout_3.addWidget(self.TableLabel_0, 1, 0, 1, 1)

        self.MailStatusTable_0 = QTableView(self.tab_2)
        self.MailStatusTable_0.setObjectName(u"MailStatusTable_0")
        self.MailStatusTable_0.setStyleSheet(u"")
        self.MailStatusTable_0.setInputMethodHints(Qt.InputMethodHint.ImhNone)

        self.gridLayout_3.addWidget(self.MailStatusTable_0, 2, 0, 1, 1)

        self.horizontalLayout_5 = QHBoxLayout()
        self.horizontalLayout_5.setObjectName(u"horizontalLayout_5")
        self.UpdateReportButton_0 = QPushButton(self.tab_2)
        self.UpdateReportButton_0.setObjectName(u"UpdateReportButton_0")
        icon2 = QIcon(QIcon.fromTheme(QIcon.ThemeIcon.SystemReboot))
        self.UpdateReportButton_0.setIcon(icon2)
        self.UpdateReportButton_0.setIconSize(QSize(13, 13))

        self.horizontalLayout_5.addWidget(self.UpdateReportButton_0)

        self.ResetMailReportUnloadedButton_0 = QPushButton(self.tab_2)
        self.ResetMailReportUnloadedButton_0.setObjectName(u"ResetMailReportUnloadedButton_0")
        icon3 = QIcon(QIcon.fromTheme(QIcon.ThemeIcon.EditDelete))
        self.ResetMailReportUnloadedButton_0.setIcon(icon3)
        self.ResetMailReportUnloadedButton_0.setIconSize(QSize(15, 15))

        self.horizontalLayout_5.addWidget(self.ResetMailReportUnloadedButton_0)

        self.ResetMailReportButton_0 = QPushButton(self.tab_2)
        self.ResetMailReportButton_0.setObjectName(u"ResetMailReportButton_0")
        self.ResetMailReportButton_0.setIcon(icon3)

        self.horizontalLayout_5.addWidget(self.ResetMailReportButton_0)

        self.OpenReportButton_0 = QPushButton(self.tab_2)
        self.OpenReportButton_0.setObjectName(u"OpenReportButton_0")
        icon4 = QIcon(QIcon.fromTheme(QIcon.ThemeIcon.DocumentPageSetup))
        self.OpenReportButton_0.setIcon(icon4)

        self.horizontalLayout_5.addWidget(self.OpenReportButton_0)

        self.ToMailReportDirButton_0 = QPushButton(self.tab_2)
        self.ToMailReportDirButton_0.setObjectName(u"ToMailReportDirButton_0")
        self.ToMailReportDirButton_0.setIcon(icon1)
        self.ToMailReportDirButton_0.setIconSize(QSize(18, 15))

        self.horizontalLayout_5.addWidget(self.ToMailReportDirButton_0)

        self.horizontalSpacer_10 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_5.addItem(self.horizontalSpacer_10)


        self.gridLayout_3.addLayout(self.horizontalLayout_5, 3, 0, 1, 1)

        self.horizontalLayout_6 = QHBoxLayout()
        self.horizontalLayout_6.setObjectName(u"horizontalLayout_6")
        self.Label_0 = QLabel(self.tab_2)
        self.Label_0.setObjectName(u"Label_0")

        self.horizontalLayout_6.addWidget(self.Label_0)

        self.TimeOfLastReportUpdatelabel_0 = QLabel(self.tab_2)
        self.TimeOfLastReportUpdatelabel_0.setObjectName(u"TimeOfLastReportUpdatelabel_0")
        self.TimeOfLastReportUpdatelabel_0.setFont(font)

        self.horizontalLayout_6.addWidget(self.TimeOfLastReportUpdatelabel_0)

        self.horizontalSpacer_8 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_6.addItem(self.horizontalSpacer_8)


        self.gridLayout_3.addLayout(self.horizontalLayout_6, 4, 0, 1, 1)

        self.horizontalLayout_7 = QHBoxLayout()
        self.horizontalLayout_7.setObjectName(u"horizontalLayout_7")
        self.horizontalSpacer_6 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_7.addItem(self.horizontalSpacer_6)

        self.LogButton_0 = QPushButton(self.tab_2)
        self.LogButton_0.setObjectName(u"LogButton_0")
        icon5 = QIcon(QIcon.fromTheme(QIcon.ThemeIcon.FormatJustifyLeft))
        self.LogButton_0.setIcon(icon5)

        self.horizontalLayout_7.addWidget(self.LogButton_0)


        self.gridLayout_3.addLayout(self.horizontalLayout_7, 5, 0, 1, 1)

        self.ConsoleTextBrowser_0 = QTextBrowser(self.tab_2)
        self.ConsoleTextBrowser_0.setObjectName(u"ConsoleTextBrowser_0")
        self.ConsoleTextBrowser_0.setSizeAdjustPolicy(QAbstractScrollArea.SizeAdjustPolicy.AdjustToContents)

        self.gridLayout_3.addWidget(self.ConsoleTextBrowser_0, 6, 0, 1, 1)

        self.gridLayout_3.setRowStretch(0, 3)
        self.gridLayout_3.setRowStretch(1, 2)
        self.gridLayout_3.setRowStretch(2, 25)
        self.gridLayout_3.setRowStretch(3, 3)
        self.gridLayout_3.setRowStretch(4, 3)
        self.gridLayout_3.setRowStretch(5, 3)
        self.gridLayout_3.setRowStretch(6, 55)

        self.gridLayout_4.addLayout(self.gridLayout_3, 0, 0, 1, 1)

        self.tabWidget.addTab(self.tab_2, "")
        self.tab = QWidget()
        self.tab.setObjectName(u"tab")
        self.gridLayout_2 = QGridLayout(self.tab)
        self.gridLayout_2.setObjectName(u"gridLayout_2")
        self.verticalLayout_19 = QVBoxLayout()
        self.verticalLayout_19.setObjectName(u"verticalLayout_19")
        self.horizontalLayout_2 = QHBoxLayout()
        self.horizontalLayout_2.setObjectName(u"horizontalLayout_2")
        self.StartButton_1 = QPushButton(self.tab)
        self.StartButton_1.setObjectName(u"StartButton_1")
        self.StartButton_1.setFont(font)
        self.StartButton_1.setStyleSheet(u"")
        self.StartButton_1.setIcon(icon)

        self.horizontalLayout_2.addWidget(self.StartButton_1)

        self.PauseCheckBox_1 = QCheckBox(self.tab)
        self.PauseCheckBox_1.setObjectName(u"PauseCheckBox_1")
        self.PauseCheckBox_1.setEnabled(True)

        self.horizontalLayout_2.addWidget(self.PauseCheckBox_1)

        self.horizontalSpacer_11 = QSpacerItem(40, 20, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_2.addItem(self.horizontalSpacer_11)

        self.label = QLabel(self.tab)
        self.label.setObjectName(u"label")

        self.horizontalLayout_2.addWidget(self.label)

        self.FileSizeLimit_spinBox_1 = QSpinBox(self.tab)
        self.FileSizeLimit_spinBox_1.setObjectName(u"FileSizeLimit_spinBox_1")
        self.FileSizeLimit_spinBox_1.setMinimum(1)
        self.FileSizeLimit_spinBox_1.setMaximum(999)
        self.FileSizeLimit_spinBox_1.setValue(1)

        self.horizontalLayout_2.addWidget(self.FileSizeLimit_spinBox_1)

        self.MB_SaveButton_1 = QPushButton(self.tab)
        self.MB_SaveButton_1.setObjectName(u"MB_SaveButton_1")

        self.horizontalLayout_2.addWidget(self.MB_SaveButton_1)

        self.horizontalSpacer_5 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_2.addItem(self.horizontalSpacer_5)

        self.ToFilesDirButton_1 = QPushButton(self.tab)
        self.ToFilesDirButton_1.setObjectName(u"ToFilesDirButton_1")
        self.ToFilesDirButton_1.setIcon(icon1)
        self.ToFilesDirButton_1.setIconSize(QSize(15, 15))

        self.horizontalLayout_2.addWidget(self.ToFilesDirButton_1)


        self.verticalLayout_19.addLayout(self.horizontalLayout_2)

        self.verticalSpacer = QSpacerItem(531, 13, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Expanding)

        self.verticalLayout_19.addItem(self.verticalSpacer)

        self.horizontalLayout_18 = QHBoxLayout()
        self.horizontalLayout_18.setObjectName(u"horizontalLayout_18")
        self.verticalLayout_9 = QVBoxLayout()
        self.verticalLayout_9.setObjectName(u"verticalLayout_9")
        self.verticalSpacer_20 = QSpacerItem(20, 18, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Expanding)

        self.verticalLayout_9.addItem(self.verticalSpacer_20)

        self.ThreadLabel_1_1 = QLabel(self.tab)
        self.ThreadLabel_1_1.setObjectName(u"ThreadLabel_1_1")
        self.ThreadLabel_1_1.setStyleSheet(u"background-color: red;\n"
"border-radius: 9px;\n"
"color: white;")
        self.ThreadLabel_1_1.setAlignment(Qt.AlignmentFlag.AlignCenter)

        self.verticalLayout_9.addWidget(self.ThreadLabel_1_1)

        self.ThreadLabel_2_1 = QLabel(self.tab)
        self.ThreadLabel_2_1.setObjectName(u"ThreadLabel_2_1")
        self.ThreadLabel_2_1.setStyleSheet(u"background-color: red;\n"
"border-radius: 9px;\n"
"color: white;")
        self.ThreadLabel_2_1.setAlignment(Qt.AlignmentFlag.AlignCenter)

        self.verticalLayout_9.addWidget(self.ThreadLabel_2_1)

        self.ThreadLabel_3_1 = QLabel(self.tab)
        self.ThreadLabel_3_1.setObjectName(u"ThreadLabel_3_1")
        self.ThreadLabel_3_1.setStyleSheet(u"background-color: red;\n"
"border-radius: 9px;\n"
"color: white;")
        self.ThreadLabel_3_1.setAlignment(Qt.AlignmentFlag.AlignCenter)

        self.verticalLayout_9.addWidget(self.ThreadLabel_3_1)

        self.verticalSpacer_16 = QSpacerItem(20, 40, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Expanding)

        self.verticalLayout_9.addItem(self.verticalSpacer_16)

        self.verticalLayout_9.setStretch(0, 3)
        self.verticalLayout_9.setStretch(1, 2)
        self.verticalLayout_9.setStretch(2, 2)
        self.verticalLayout_9.setStretch(3, 2)
        self.verticalLayout_9.setStretch(4, 6)

        self.horizontalLayout_18.addLayout(self.verticalLayout_9)

        self.PriceStatusTableView_1 = QTableView(self.tab)
        self.PriceStatusTableView_1.setObjectName(u"PriceStatusTableView_1")
        self.PriceStatusTableView_1.setStyleSheet(u"")
        self.PriceStatusTableView_1.setInputMethodHints(Qt.InputMethodHint.ImhNone)

        self.horizontalLayout_18.addWidget(self.PriceStatusTableView_1)

        self.horizontalSpacer_2 = QSpacerItem(50, 20, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_18.addItem(self.horizontalSpacer_2)


        self.verticalLayout_19.addLayout(self.horizontalLayout_18)

        self.verticalSpacer_2 = QSpacerItem(850, 13, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Expanding)

        self.verticalLayout_19.addItem(self.verticalSpacer_2)

        self.horizontalLayout_38 = QHBoxLayout()
        self.horizontalLayout_38.setObjectName(u"horizontalLayout_38")
        self.verticalLayout_15 = QVBoxLayout()
        self.verticalLayout_15.setObjectName(u"verticalLayout_15")
        self.horizontalLayout_8 = QHBoxLayout()
        self.horizontalLayout_8.setObjectName(u"horizontalLayout_8")
        self.horizontalSpacer_9 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_8.addItem(self.horizontalSpacer_9)

        self.LogButton_1 = QPushButton(self.tab)
        self.LogButton_1.setObjectName(u"LogButton_1")
        self.LogButton_1.setIcon(icon5)

        self.horizontalLayout_8.addWidget(self.LogButton_1)


        self.verticalLayout_15.addLayout(self.horizontalLayout_8)

        self.ConsoleTextBrowser_1 = QTextBrowser(self.tab)
        self.ConsoleTextBrowser_1.setObjectName(u"ConsoleTextBrowser_1")
        self.ConsoleTextBrowser_1.setSizeAdjustPolicy(QAbstractScrollArea.SizeAdjustPolicy.AdjustToContents)

        self.verticalLayout_15.addWidget(self.ConsoleTextBrowser_1)


        self.horizontalLayout_38.addLayout(self.verticalLayout_15)

        self.verticalLayout_18 = QVBoxLayout()
        self.verticalLayout_18.setObjectName(u"verticalLayout_18")
        self.NotMatchedLabel_1 = QLabel(self.tab)
        self.NotMatchedLabel_1.setObjectName(u"NotMatchedLabel_1")
        self.NotMatchedLabel_1.setFont(font)
        self.NotMatchedLabel_1.setAlignment(Qt.AlignmentFlag.AlignCenter)

        self.verticalLayout_18.addWidget(self.NotMatchedLabel_1)

        self.verticalLayout = QVBoxLayout()
        self.verticalLayout.setObjectName(u"verticalLayout")
        self.NotMatchedTableView_1 = QTableView(self.tab)
        self.NotMatchedTableView_1.setObjectName(u"NotMatchedTableView_1")

        self.verticalLayout.addWidget(self.NotMatchedTableView_1)

        self.Label_1 = QLabel(self.tab)
        self.Label_1.setObjectName(u"Label_1")

        self.verticalLayout.addWidget(self.Label_1)

        self.TimeOfLastReportUpdatelabel_1 = QLabel(self.tab)
        self.TimeOfLastReportUpdatelabel_1.setObjectName(u"TimeOfLastReportUpdatelabel_1")
        self.TimeOfLastReportUpdatelabel_1.setFont(font)

        self.verticalLayout.addWidget(self.TimeOfLastReportUpdatelabel_1)

        self.horizontalLayout_9 = QHBoxLayout()
        self.horizontalLayout_9.setObjectName(u"horizontalLayout_9")
        self.OpenReportButton_1 = QPushButton(self.tab)
        self.OpenReportButton_1.setObjectName(u"OpenReportButton_1")
        self.OpenReportButton_1.setIcon(icon4)

        self.horizontalLayout_9.addWidget(self.OpenReportButton_1)

        self.ToReportDirButton_1 = QPushButton(self.tab)
        self.ToReportDirButton_1.setObjectName(u"ToReportDirButton_1")
        self.ToReportDirButton_1.setIcon(icon1)
        self.ToReportDirButton_1.setIconSize(QSize(18, 15))

        self.horizontalLayout_9.addWidget(self.ToReportDirButton_1)


        self.verticalLayout.addLayout(self.horizontalLayout_9)

        self.horizontalLayout_10 = QHBoxLayout()
        self.horizontalLayout_10.setObjectName(u"horizontalLayout_10")
        self.UpdateReportButton_1 = QPushButton(self.tab)
        self.UpdateReportButton_1.setObjectName(u"UpdateReportButton_1")
        self.UpdateReportButton_1.setIcon(icon2)
        self.UpdateReportButton_1.setIconSize(QSize(13, 13))

        self.horizontalLayout_10.addWidget(self.UpdateReportButton_1)

        self.ResetPriceReportButton_1 = QPushButton(self.tab)
        self.ResetPriceReportButton_1.setObjectName(u"ResetPriceReportButton_1")
        self.ResetPriceReportButton_1.setIcon(icon3)
        self.ResetPriceReportButton_1.setIconSize(QSize(15, 15))

        self.horizontalLayout_10.addWidget(self.ResetPriceReportButton_1)


        self.verticalLayout.addLayout(self.horizontalLayout_10)


        self.verticalLayout_18.addLayout(self.verticalLayout)


        self.horizontalLayout_38.addLayout(self.verticalLayout_18)

        self.horizontalLayout_38.setStretch(0, 7)
        self.horizontalLayout_38.setStretch(1, 3)

        self.verticalLayout_19.addLayout(self.horizontalLayout_38)

        self.horizontalLayout_3 = QHBoxLayout()
        self.horizontalLayout_3.setObjectName(u"horizontalLayout_3")
        self.progressBar_1 = QProgressBar(self.tab)
        self.progressBar_1.setObjectName(u"progressBar_1")
        self.progressBar_1.setMaximumSize(QSize(16777215, 14))
        self.progressBar_1.setStyleSheet(u"")
        self.progressBar_1.setValue(0)
        self.progressBar_1.setTextVisible(False)

        self.horizontalLayout_3.addWidget(self.progressBar_1)

        self.ProgressLabel_1 = QLabel(self.tab)
        self.ProgressLabel_1.setObjectName(u"ProgressLabel_1")

        self.horizontalLayout_3.addWidget(self.ProgressLabel_1)

        self.TotalTimeLabel = QLabel(self.tab)
        self.TotalTimeLabel.setObjectName(u"TotalTimeLabel")
        self.TotalTimeLabel.setFrameShape(QFrame.Shape.NoFrame)

        self.horizontalLayout_3.addWidget(self.TotalTimeLabel)

        self.horizontalSpacer_4 = QSpacerItem(50, 20, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_3.addItem(self.horizontalSpacer_4)

        self.progressBar_1_1 = QProgressBar(self.tab)
        self.progressBar_1_1.setObjectName(u"progressBar_1_1")
        self.progressBar_1_1.setMaximumSize(QSize(16777215, 14))
        self.progressBar_1_1.setStyleSheet(u"")
        self.progressBar_1_1.setValue(0)
        self.progressBar_1_1.setTextVisible(False)

        self.horizontalLayout_3.addWidget(self.progressBar_1_1)

        self.ProgressLabel_1_1 = QLabel(self.tab)
        self.ProgressLabel_1_1.setObjectName(u"ProgressLabel_1_1")

        self.horizontalLayout_3.addWidget(self.ProgressLabel_1_1)

        self.TotalTimeLabel_1_1 = QLabel(self.tab)
        self.TotalTimeLabel_1_1.setObjectName(u"TotalTimeLabel_1_1")
        self.TotalTimeLabel_1_1.setFrameShape(QFrame.Shape.NoFrame)

        self.horizontalLayout_3.addWidget(self.TotalTimeLabel_1_1)

        self.horizontalSpacer_26 = QSpacerItem(50, 20, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_3.addItem(self.horizontalSpacer_26)

        self.progressBar_1_2 = QProgressBar(self.tab)
        self.progressBar_1_2.setObjectName(u"progressBar_1_2")
        self.progressBar_1_2.setMaximumSize(QSize(16777215, 14))
        self.progressBar_1_2.setStyleSheet(u"")
        self.progressBar_1_2.setValue(0)
        self.progressBar_1_2.setTextVisible(False)

        self.horizontalLayout_3.addWidget(self.progressBar_1_2)

        self.ProgressLabel_1_2 = QLabel(self.tab)
        self.ProgressLabel_1_2.setObjectName(u"ProgressLabel_1_2")

        self.horizontalLayout_3.addWidget(self.ProgressLabel_1_2)

        self.TotalTimeLabel_1_2 = QLabel(self.tab)
        self.TotalTimeLabel_1_2.setObjectName(u"TotalTimeLabel_1_2")
        self.TotalTimeLabel_1_2.setFrameShape(QFrame.Shape.NoFrame)

        self.horizontalLayout_3.addWidget(self.TotalTimeLabel_1_2)


        self.verticalLayout_19.addLayout(self.horizontalLayout_3)

        self.verticalLayout_19.setStretch(0, 3)
        self.verticalLayout_19.setStretch(1, 1)
        self.verticalLayout_19.setStretch(2, 10)
        self.verticalLayout_19.setStretch(3, 1)
        self.verticalLayout_19.setStretch(4, 35)

        self.gridLayout_2.addLayout(self.verticalLayout_19, 0, 0, 1, 1)

        self.tabWidget.addTab(self.tab, "")
        self.tab_4 = QWidget()
        self.tab_4.setObjectName(u"tab_4")
        self.gridLayout_16 = QGridLayout(self.tab_4)
        self.gridLayout_16.setObjectName(u"gridLayout_16")
        self.verticalLayout_17 = QVBoxLayout()
        self.verticalLayout_17.setObjectName(u"verticalLayout_17")
        self.horizontalLayout_17 = QHBoxLayout()
        self.horizontalLayout_17.setObjectName(u"horizontalLayout_17")
        self.StartButton_3 = QPushButton(self.tab_4)
        self.StartButton_3.setObjectName(u"StartButton_3")
        self.StartButton_3.setFont(font)
        self.StartButton_3.setStyleSheet(u"")
        self.StartButton_3.setIcon(icon)

        self.horizontalLayout_17.addWidget(self.StartButton_3)

        self.PauseCheckBox_3 = QCheckBox(self.tab_4)
        self.PauseCheckBox_3.setObjectName(u"PauseCheckBox_3")
        self.PauseCheckBox_3.setEnabled(True)

        self.horizontalLayout_17.addWidget(self.PauseCheckBox_3)

        self.horizontalSpacer_29 = QSpacerItem(40, 20, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_17.addItem(self.horizontalSpacer_29)

        self.label_2 = QLabel(self.tab_4)
        self.label_2.setObjectName(u"label_2")

        self.horizontalLayout_17.addWidget(self.label_2)

        self.FileSizeLimit_spinBox_2 = QSpinBox(self.tab_4)
        self.FileSizeLimit_spinBox_2.setObjectName(u"FileSizeLimit_spinBox_2")
        self.FileSizeLimit_spinBox_2.setMinimum(1)
        self.FileSizeLimit_spinBox_2.setMaximum(999)
        self.FileSizeLimit_spinBox_2.setValue(1)

        self.horizontalLayout_17.addWidget(self.FileSizeLimit_spinBox_2)

        self.MB_SaveButton_2 = QPushButton(self.tab_4)
        self.MB_SaveButton_2.setObjectName(u"MB_SaveButton_2")

        self.horizontalLayout_17.addWidget(self.MB_SaveButton_2)

        self.horizontalSpacer_25 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_17.addItem(self.horizontalSpacer_25)

        self.ToFilesDirButton_3 = QPushButton(self.tab_4)
        self.ToFilesDirButton_3.setObjectName(u"ToFilesDirButton_3")
        self.ToFilesDirButton_3.setIcon(icon1)
        self.ToFilesDirButton_3.setIconSize(QSize(15, 15))

        self.horizontalLayout_17.addWidget(self.ToFilesDirButton_3)


        self.verticalLayout_17.addLayout(self.horizontalLayout_17)

        self.verticalSpacer_8 = QSpacerItem(850, 13, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Expanding)

        self.verticalLayout_17.addItem(self.verticalSpacer_8)

        self.horizontalLayout_27 = QHBoxLayout()
        self.horizontalLayout_27.setObjectName(u"horizontalLayout_27")
        self.verticalLayout_16 = QVBoxLayout()
        self.verticalLayout_16.setObjectName(u"verticalLayout_16")
        self.verticalSpacer_21 = QSpacerItem(20, 28, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Expanding)

        self.verticalLayout_16.addItem(self.verticalSpacer_21)

        self.ThreadLabel_1_3 = QLabel(self.tab_4)
        self.ThreadLabel_1_3.setObjectName(u"ThreadLabel_1_3")
        self.ThreadLabel_1_3.setStyleSheet(u"background-color: red;\n"
"border-radius: 9px;\n"
"color: white;")
        self.ThreadLabel_1_3.setAlignment(Qt.AlignmentFlag.AlignCenter)

        self.verticalLayout_16.addWidget(self.ThreadLabel_1_3)

        self.ThreadLabel_2_3 = QLabel(self.tab_4)
        self.ThreadLabel_2_3.setObjectName(u"ThreadLabel_2_3")
        self.ThreadLabel_2_3.setStyleSheet(u"background-color: red;\n"
"border-radius: 9px;\n"
"color: white;")
        self.ThreadLabel_2_3.setAlignment(Qt.AlignmentFlag.AlignCenter)

        self.verticalLayout_16.addWidget(self.ThreadLabel_2_3)

        self.verticalSpacer_17 = QSpacerItem(20, 28, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Expanding)

        self.verticalLayout_16.addItem(self.verticalSpacer_17)

        self.verticalLayout_16.setStretch(0, 1)
        self.verticalLayout_16.setStretch(1, 1)
        self.verticalLayout_16.setStretch(2, 1)
        self.verticalLayout_16.setStretch(3, 3)

        self.horizontalLayout_27.addLayout(self.verticalLayout_16)

        self.PriceStatusTableView_3 = QTableView(self.tab_4)
        self.PriceStatusTableView_3.setObjectName(u"PriceStatusTableView_3")
        self.PriceStatusTableView_3.setStyleSheet(u"")
        self.PriceStatusTableView_3.setInputMethodHints(Qt.InputMethodHint.ImhNone)

        self.horizontalLayout_27.addWidget(self.PriceStatusTableView_3)

        self.horizontalSpacer_27 = QSpacerItem(50, 20, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_27.addItem(self.horizontalSpacer_27)


        self.verticalLayout_17.addLayout(self.horizontalLayout_27)

        self.verticalSpacer_9 = QSpacerItem(531, 13, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Expanding)

        self.verticalLayout_17.addItem(self.verticalSpacer_9)

        self.gridLayout_11 = QGridLayout()
        self.gridLayout_11.setObjectName(u"gridLayout_11")
        self.horizontalLayout_19 = QHBoxLayout()
        self.horizontalLayout_19.setObjectName(u"horizontalLayout_19")
        self.horizontalSpacer_28 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_19.addItem(self.horizontalSpacer_28)

        self.LogButton_3 = QPushButton(self.tab_4)
        self.LogButton_3.setObjectName(u"LogButton_3")
        self.LogButton_3.setIcon(icon5)

        self.horizontalLayout_19.addWidget(self.LogButton_3)


        self.gridLayout_11.addLayout(self.horizontalLayout_19, 0, 0, 1, 1)

        self.ConsoleTextBrowser_3 = QTextBrowser(self.tab_4)
        self.ConsoleTextBrowser_3.setObjectName(u"ConsoleTextBrowser_3")
        self.ConsoleTextBrowser_3.setSizeAdjustPolicy(QAbstractScrollArea.SizeAdjustPolicy.AdjustToContents)

        self.gridLayout_11.addWidget(self.ConsoleTextBrowser_3, 1, 0, 2, 1)

        self.verticalLayout_6 = QVBoxLayout()
        self.verticalLayout_6.setObjectName(u"verticalLayout_6")
        self.NotMatchedTableView_3 = QTableView(self.tab_4)
        self.NotMatchedTableView_3.setObjectName(u"NotMatchedTableView_3")

        self.verticalLayout_6.addWidget(self.NotMatchedTableView_3)

        self.Label_3 = QLabel(self.tab_4)
        self.Label_3.setObjectName(u"Label_3")

        self.verticalLayout_6.addWidget(self.Label_3)

        self.TimeOfLastReportUpdatelabel_3 = QLabel(self.tab_4)
        self.TimeOfLastReportUpdatelabel_3.setObjectName(u"TimeOfLastReportUpdatelabel_3")
        self.TimeOfLastReportUpdatelabel_3.setFont(font)

        self.verticalLayout_6.addWidget(self.TimeOfLastReportUpdatelabel_3)

        self.horizontalLayout_20 = QHBoxLayout()
        self.horizontalLayout_20.setObjectName(u"horizontalLayout_20")
        self.OpenReportButton_3 = QPushButton(self.tab_4)
        self.OpenReportButton_3.setObjectName(u"OpenReportButton_3")
        self.OpenReportButton_3.setIcon(icon4)

        self.horizontalLayout_20.addWidget(self.OpenReportButton_3)

        self.ToReportDirButton_3 = QPushButton(self.tab_4)
        self.ToReportDirButton_3.setObjectName(u"ToReportDirButton_3")
        self.ToReportDirButton_3.setIcon(icon1)
        self.ToReportDirButton_3.setIconSize(QSize(18, 15))

        self.horizontalLayout_20.addWidget(self.ToReportDirButton_3)


        self.verticalLayout_6.addLayout(self.horizontalLayout_20)

        self.horizontalLayout_21 = QHBoxLayout()
        self.horizontalLayout_21.setObjectName(u"horizontalLayout_21")
        self.UpdateReportButton_3 = QPushButton(self.tab_4)
        self.UpdateReportButton_3.setObjectName(u"UpdateReportButton_3")
        self.UpdateReportButton_3.setIcon(icon2)
        self.UpdateReportButton_3.setIconSize(QSize(13, 13))

        self.horizontalLayout_21.addWidget(self.UpdateReportButton_3)

        self.ResetPriceReportButton_3 = QPushButton(self.tab_4)
        self.ResetPriceReportButton_3.setObjectName(u"ResetPriceReportButton_3")
        self.ResetPriceReportButton_3.setIcon(icon3)
        self.ResetPriceReportButton_3.setIconSize(QSize(15, 15))

        self.horizontalLayout_21.addWidget(self.ResetPriceReportButton_3)


        self.verticalLayout_6.addLayout(self.horizontalLayout_21)


        self.gridLayout_11.addLayout(self.verticalLayout_6, 2, 1, 1, 1)

        self.horizontalLayout_22 = QHBoxLayout()
        self.horizontalLayout_22.setObjectName(u"horizontalLayout_22")
        self.progressBar_3 = QProgressBar(self.tab_4)
        self.progressBar_3.setObjectName(u"progressBar_3")
        self.progressBar_3.setMaximumSize(QSize(16777215, 14))
        self.progressBar_3.setStyleSheet(u"")
        self.progressBar_3.setValue(0)
        self.progressBar_3.setTextVisible(False)

        self.horizontalLayout_22.addWidget(self.progressBar_3)

        self.ProgressLabel_3 = QLabel(self.tab_4)
        self.ProgressLabel_3.setObjectName(u"ProgressLabel_3")

        self.horizontalLayout_22.addWidget(self.ProgressLabel_3)

        self.TotalTimeLabel_3 = QLabel(self.tab_4)
        self.TotalTimeLabel_3.setObjectName(u"TotalTimeLabel_3")
        self.TotalTimeLabel_3.setFrameShape(QFrame.Shape.NoFrame)

        self.horizontalLayout_22.addWidget(self.TotalTimeLabel_3)

        self.horizontalSpacer_32 = QSpacerItem(50, 20, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_22.addItem(self.horizontalSpacer_32)

        self.progressBar_3_1 = QProgressBar(self.tab_4)
        self.progressBar_3_1.setObjectName(u"progressBar_3_1")
        self.progressBar_3_1.setMaximumSize(QSize(16777215, 14))
        self.progressBar_3_1.setStyleSheet(u"")
        self.progressBar_3_1.setValue(0)
        self.progressBar_3_1.setTextVisible(False)

        self.horizontalLayout_22.addWidget(self.progressBar_3_1)

        self.ProgressLabel_3_1 = QLabel(self.tab_4)
        self.ProgressLabel_3_1.setObjectName(u"ProgressLabel_3_1")

        self.horizontalLayout_22.addWidget(self.ProgressLabel_3_1)

        self.TotalTimeLabel_3_1 = QLabel(self.tab_4)
        self.TotalTimeLabel_3_1.setObjectName(u"TotalTimeLabel_3_1")
        self.TotalTimeLabel_3_1.setFrameShape(QFrame.Shape.NoFrame)

        self.horizontalLayout_22.addWidget(self.TotalTimeLabel_3_1)


        self.gridLayout_11.addLayout(self.horizontalLayout_22, 3, 0, 1, 1)

        self.horizontalSpacer_30 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.gridLayout_11.addItem(self.horizontalSpacer_30, 3, 1, 1, 1)

        self.NotMatchedLabel_3 = QLabel(self.tab_4)
        self.NotMatchedLabel_3.setObjectName(u"NotMatchedLabel_3")
        self.NotMatchedLabel_3.setFont(font)
        self.NotMatchedLabel_3.setAlignment(Qt.AlignmentFlag.AlignCenter)

        self.gridLayout_11.addWidget(self.NotMatchedLabel_3, 0, 1, 1, 1)

        self.gridLayout_11.setColumnStretch(0, 7)
        self.gridLayout_11.setColumnStretch(1, 3)

        self.verticalLayout_17.addLayout(self.gridLayout_11)

        self.verticalLayout_17.setStretch(0, 3)
        self.verticalLayout_17.setStretch(1, 1)
        self.verticalLayout_17.setStretch(2, 10)
        self.verticalLayout_17.setStretch(3, 1)
        self.verticalLayout_17.setStretch(4, 35)

        self.gridLayout_16.addLayout(self.verticalLayout_17, 0, 0, 1, 1)

        self.tabWidget.addTab(self.tab_4, "")
        self.tab_5 = QWidget()
        self.tab_5.setObjectName(u"tab_5")
        self.gridLayout_5 = QGridLayout(self.tab_5)
        self.gridLayout_5.setObjectName(u"gridLayout_5")
        self.verticalLayout_4 = QVBoxLayout()
        self.verticalLayout_4.setObjectName(u"verticalLayout_4")
        self.horizontalLayout_25 = QHBoxLayout()
        self.horizontalLayout_25.setObjectName(u"horizontalLayout_25")
        self.StartButton_4 = QPushButton(self.tab_5)
        self.StartButton_4.setObjectName(u"StartButton_4")
        self.StartButton_4.setFont(font)
        self.StartButton_4.setStyleSheet(u"")
        self.StartButton_4.setIcon(icon)

        self.horizontalLayout_25.addWidget(self.StartButton_4)

        self.PauseCheckBox_4 = QCheckBox(self.tab_5)
        self.PauseCheckBox_4.setObjectName(u"PauseCheckBox_4")
        self.PauseCheckBox_4.setEnabled(True)

        self.horizontalLayout_25.addWidget(self.PauseCheckBox_4)

        self.SendCheckBox_4 = QCheckBox(self.tab_5)
        self.SendCheckBox_4.setObjectName(u"SendCheckBox_4")

        self.horizontalLayout_25.addWidget(self.SendCheckBox_4)

        self.horizontalSpacer_34 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_25.addItem(self.horizontalSpacer_34)

        self.ToFilesDirButton_4 = QPushButton(self.tab_5)
        self.ToFilesDirButton_4.setObjectName(u"ToFilesDirButton_4")
        self.ToFilesDirButton_4.setIcon(icon1)
        self.ToFilesDirButton_4.setIconSize(QSize(15, 15))

        self.horizontalLayout_25.addWidget(self.ToFilesDirButton_4)


        self.verticalLayout_4.addLayout(self.horizontalLayout_25)

        self.verticalSpacer_13 = QSpacerItem(730, 13, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Expanding)

        self.verticalLayout_4.addItem(self.verticalSpacer_13)

        self.horizontalLayout = QHBoxLayout()
        self.horizontalLayout.setObjectName(u"horizontalLayout")
        self.verticalLayout_2 = QVBoxLayout()
        self.verticalLayout_2.setObjectName(u"verticalLayout_2")
        self.verticalSpacer_19 = QSpacerItem(20, 40, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Expanding)

        self.verticalLayout_2.addItem(self.verticalSpacer_19)

        self.ThreadLabel_1_4 = QLabel(self.tab_5)
        self.ThreadLabel_1_4.setObjectName(u"ThreadLabel_1_4")
        self.ThreadLabel_1_4.setStyleSheet(u"background-color: red;\n"
"border-radius: 9px;\n"
"color: white;")
        self.ThreadLabel_1_4.setAlignment(Qt.AlignmentFlag.AlignCenter)

        self.verticalLayout_2.addWidget(self.ThreadLabel_1_4)

        self.ThreadLabel_2_4 = QLabel(self.tab_5)
        self.ThreadLabel_2_4.setObjectName(u"ThreadLabel_2_4")
        self.ThreadLabel_2_4.setStyleSheet(u"background-color: red;\n"
"border-radius: 9px;\n"
"color: white;")
        self.ThreadLabel_2_4.setAlignment(Qt.AlignmentFlag.AlignCenter)

        self.verticalLayout_2.addWidget(self.ThreadLabel_2_4)

        self.verticalSpacer_18 = QSpacerItem(20, 40, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Expanding)

        self.verticalLayout_2.addItem(self.verticalSpacer_18)

        self.verticalLayout_2.setStretch(0, 1)
        self.verticalLayout_2.setStretch(1, 1)
        self.verticalLayout_2.setStretch(2, 1)
        self.verticalLayout_2.setStretch(3, 3)

        self.horizontalLayout.addLayout(self.verticalLayout_2)

        self.PriceStatusTableView_4 = QTableView(self.tab_5)
        self.PriceStatusTableView_4.setObjectName(u"PriceStatusTableView_4")

        self.horizontalLayout.addWidget(self.PriceStatusTableView_4)

        self.horizontalSpacer_36 = QSpacerItem(50, 20, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Minimum)

        self.horizontalLayout.addItem(self.horizontalSpacer_36)


        self.verticalLayout_4.addLayout(self.horizontalLayout)

        self.verticalSpacer_12 = QSpacerItem(730, 13, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Expanding)

        self.verticalLayout_4.addItem(self.verticalSpacer_12)

        self.gridLayout_15 = QGridLayout()
        self.gridLayout_15.setObjectName(u"gridLayout_15")
        self.horizontalLayout_24 = QHBoxLayout()
        self.horizontalLayout_24.setObjectName(u"horizontalLayout_24")
        self.horizontalSpacer_33 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_24.addItem(self.horizontalSpacer_33)

        self.LogButton_4 = QPushButton(self.tab_5)
        self.LogButton_4.setObjectName(u"LogButton_4")
        self.LogButton_4.setIcon(icon5)

        self.horizontalLayout_24.addWidget(self.LogButton_4)


        self.gridLayout_15.addLayout(self.horizontalLayout_24, 0, 0, 1, 1)

        self.NotMatchedLabel_4 = QLabel(self.tab_5)
        self.NotMatchedLabel_4.setObjectName(u"NotMatchedLabel_4")
        self.NotMatchedLabel_4.setFont(font)
        self.NotMatchedLabel_4.setAlignment(Qt.AlignmentFlag.AlignCenter)

        self.gridLayout_15.addWidget(self.NotMatchedLabel_4, 0, 1, 1, 1)

        self.verticalLayout_8 = QVBoxLayout()
        self.verticalLayout_8.setObjectName(u"verticalLayout_8")
        self.ConsoleTextBrowser_4 = QTextBrowser(self.tab_5)
        self.ConsoleTextBrowser_4.setObjectName(u"ConsoleTextBrowser_4")
        self.ConsoleTextBrowser_4.setSizeAdjustPolicy(QAbstractScrollArea.SizeAdjustPolicy.AdjustToContents)

        self.verticalLayout_8.addWidget(self.ConsoleTextBrowser_4)

        self.horizontalLayout_26 = QHBoxLayout()
        self.horizontalLayout_26.setObjectName(u"horizontalLayout_26")
        self.progressBar_4 = QProgressBar(self.tab_5)
        self.progressBar_4.setObjectName(u"progressBar_4")
        self.progressBar_4.setMaximumSize(QSize(16777215, 14))
        self.progressBar_4.setStyleSheet(u"")
        self.progressBar_4.setValue(0)
        self.progressBar_4.setTextVisible(False)

        self.horizontalLayout_26.addWidget(self.progressBar_4)

        self.ProgressLabel_4 = QLabel(self.tab_5)
        self.ProgressLabel_4.setObjectName(u"ProgressLabel_4")

        self.horizontalLayout_26.addWidget(self.ProgressLabel_4)

        self.TotalTimeLabel_4 = QLabel(self.tab_5)
        self.TotalTimeLabel_4.setObjectName(u"TotalTimeLabel_4")
        self.TotalTimeLabel_4.setFrameShape(QFrame.Shape.NoFrame)

        self.horizontalLayout_26.addWidget(self.TotalTimeLabel_4)

        self.horizontalSpacer_37 = QSpacerItem(50, 20, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_26.addItem(self.horizontalSpacer_37)

        self.progressBar_4_1 = QProgressBar(self.tab_5)
        self.progressBar_4_1.setObjectName(u"progressBar_4_1")
        self.progressBar_4_1.setMaximumSize(QSize(16777215, 14))
        self.progressBar_4_1.setValue(0)
        self.progressBar_4_1.setTextVisible(False)

        self.horizontalLayout_26.addWidget(self.progressBar_4_1)

        self.ProgressLabel_4_1 = QLabel(self.tab_5)
        self.ProgressLabel_4_1.setObjectName(u"ProgressLabel_4_1")

        self.horizontalLayout_26.addWidget(self.ProgressLabel_4_1)

        self.TotalTimeLabel_4_1 = QLabel(self.tab_5)
        self.TotalTimeLabel_4_1.setObjectName(u"TotalTimeLabel_4_1")

        self.horizontalLayout_26.addWidget(self.TotalTimeLabel_4_1)


        self.verticalLayout_8.addLayout(self.horizontalLayout_26)


        self.gridLayout_15.addLayout(self.verticalLayout_8, 1, 0, 1, 1)

        self.verticalLayout_7 = QVBoxLayout()
        self.verticalLayout_7.setObjectName(u"verticalLayout_7")
        self.FinalPriceSendTableView_4 = QTableView(self.tab_5)
        self.FinalPriceSendTableView_4.setObjectName(u"FinalPriceSendTableView_4")

        self.verticalLayout_7.addWidget(self.FinalPriceSendTableView_4)

        self.Label_4 = QLabel(self.tab_5)
        self.Label_4.setObjectName(u"Label_4")

        self.verticalLayout_7.addWidget(self.Label_4)

        self.TimeOfLastReportUpdatelabel_4 = QLabel(self.tab_5)
        self.TimeOfLastReportUpdatelabel_4.setObjectName(u"TimeOfLastReportUpdatelabel_4")
        self.TimeOfLastReportUpdatelabel_4.setFont(font)

        self.verticalLayout_7.addWidget(self.TimeOfLastReportUpdatelabel_4)

        self.gridLayout_14 = QGridLayout()
        self.gridLayout_14.setObjectName(u"gridLayout_14")
        self.OpenReportButton_4 = QPushButton(self.tab_5)
        self.OpenReportButton_4.setObjectName(u"OpenReportButton_4")
        self.OpenReportButton_4.setIcon(icon4)

        self.gridLayout_14.addWidget(self.OpenReportButton_4, 0, 0, 1, 1)

        self.ToReportDirButton_4 = QPushButton(self.tab_5)
        self.ToReportDirButton_4.setObjectName(u"ToReportDirButton_4")
        self.ToReportDirButton_4.setIcon(icon1)
        self.ToReportDirButton_4.setIconSize(QSize(18, 15))

        self.gridLayout_14.addWidget(self.ToReportDirButton_4, 0, 1, 1, 2)

        self.UpdateReportButton_4 = QPushButton(self.tab_5)
        self.UpdateReportButton_4.setObjectName(u"UpdateReportButton_4")
        self.UpdateReportButton_4.setIcon(icon2)
        self.UpdateReportButton_4.setIconSize(QSize(13, 13))

        self.gridLayout_14.addWidget(self.UpdateReportButton_4, 1, 0, 1, 2)

        self.ResetPriceReportButton_4 = QPushButton(self.tab_5)
        self.ResetPriceReportButton_4.setObjectName(u"ResetPriceReportButton_4")
        self.ResetPriceReportButton_4.setIcon(icon3)
        self.ResetPriceReportButton_4.setIconSize(QSize(15, 15))

        self.gridLayout_14.addWidget(self.ResetPriceReportButton_4, 1, 2, 1, 1)


        self.verticalLayout_7.addLayout(self.gridLayout_14)


        self.gridLayout_15.addLayout(self.verticalLayout_7, 1, 1, 1, 1)

        self.gridLayout_15.setColumnStretch(0, 7)
        self.gridLayout_15.setColumnStretch(1, 3)

        self.verticalLayout_4.addLayout(self.gridLayout_15)

        self.verticalLayout_4.setStretch(0, 3)
        self.verticalLayout_4.setStretch(1, 1)
        self.verticalLayout_4.setStretch(2, 10)
        self.verticalLayout_4.setStretch(3, 1)
        self.verticalLayout_4.setStretch(4, 35)

        self.gridLayout_5.addLayout(self.verticalLayout_4, 0, 0, 1, 1)

        self.tabWidget.addTab(self.tab_5, "")
        self.tab_6 = QWidget()
        self.tab_6.setObjectName(u"tab_6")
        self.gridLayout_19 = QGridLayout(self.tab_6)
        self.gridLayout_19.setObjectName(u"gridLayout_19")
        self.verticalLayout_14 = QVBoxLayout()
        self.verticalLayout_14.setObjectName(u"verticalLayout_14")
        self.horizontalLayout_29 = QHBoxLayout()
        self.horizontalLayout_29.setObjectName(u"horizontalLayout_29")
        self.CreateButton_5 = QPushButton(self.tab_6)
        self.CreateButton_5.setObjectName(u"CreateButton_5")

        self.horizontalLayout_29.addWidget(self.CreateButton_5)

        self.NeedToSend_checkBox_5 = QCheckBox(self.tab_6)
        self.NeedToSend_checkBox_5.setObjectName(u"NeedToSend_checkBox_5")
        font2 = QFont()
        font2.setPointSize(10)
        self.NeedToSend_checkBox_5.setFont(font2)

        self.horizontalLayout_29.addWidget(self.NeedToSend_checkBox_5)

        self.horizontalSpacer_39 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_29.addItem(self.horizontalSpacer_39)


        self.verticalLayout_14.addLayout(self.horizontalLayout_29)

        self.horizontalLayout_28 = QHBoxLayout()
        self.horizontalLayout_28.setObjectName(u"horizontalLayout_28")
        self.horizontalSpacer_41 = QSpacerItem(20, 20, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_28.addItem(self.horizontalSpacer_41)

        self.verticalLayout_10 = QVBoxLayout()
        self.verticalLayout_10.setObjectName(u"verticalLayout_10")
        self.morning_checkBox = QCheckBox(self.tab_6)
        self.morning_checkBox.setObjectName(u"morning_checkBox")
        self.morning_checkBox.setFont(font2)

        self.verticalLayout_10.addWidget(self.morning_checkBox)

        self.evening_checkBox = QCheckBox(self.tab_6)
        self.evening_checkBox.setObjectName(u"evening_checkBox")
        self.evening_checkBox.setFont(font2)

        self.verticalLayout_10.addWidget(self.evening_checkBox)


        self.horizontalLayout_28.addLayout(self.verticalLayout_10)

        self.horizontalSpacer_38 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_28.addItem(self.horizontalSpacer_38)


        self.verticalLayout_14.addLayout(self.horizontalLayout_28)

        self.verticalSpacer_14 = QSpacerItem(20, 40, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Expanding)

        self.verticalLayout_14.addItem(self.verticalSpacer_14)

        self.verticalLayout_13 = QVBoxLayout()
        self.verticalLayout_13.setObjectName(u"verticalLayout_13")
        self.groupBox_4 = QGroupBox(self.tab_6)
        self.groupBox_4.setObjectName(u"groupBox_4")
        font3 = QFont()
        font3.setPointSize(12)
        self.groupBox_4.setFont(font3)
        self.gridLayout_17 = QGridLayout(self.groupBox_4)
        self.gridLayout_17.setObjectName(u"gridLayout_17")
        self.verticalLayout_12 = QVBoxLayout()
        self.verticalLayout_12.setObjectName(u"verticalLayout_12")
        self.horizontalLayout_34 = QHBoxLayout()
        self.horizontalLayout_34.setObjectName(u"horizontalLayout_34")
        self.GetPathChose_1_radioButton = QRadioButton(self.groupBox_4)
        self.GetPathChose_1_radioButton.setObjectName(u"GetPathChose_1_radioButton")
        self.GetPathChose_1_radioButton.setFont(font2)

        self.horizontalLayout_34.addWidget(self.GetPathChose_1_radioButton)

        self.default_get_path_lineEdit = QLineEdit(self.groupBox_4)
        self.default_get_path_lineEdit.setObjectName(u"default_get_path_lineEdit")
        self.default_get_path_lineEdit.setFont(font2)
        self.default_get_path_lineEdit.setReadOnly(True)

        self.horizontalLayout_34.addWidget(self.default_get_path_lineEdit)

        self.OpenGetDir_pushButton_5 = QPushButton(self.groupBox_4)
        self.OpenGetDir_pushButton_5.setObjectName(u"OpenGetDir_pushButton_5")
        self.OpenGetDir_pushButton_5.setFont(font2)
        self.OpenGetDir_pushButton_5.setIcon(icon1)

        self.horizontalLayout_34.addWidget(self.OpenGetDir_pushButton_5)

        self.horizontalSpacer_45 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_34.addItem(self.horizontalSpacer_45)

        self.horizontalLayout_34.setStretch(1, 2)
        self.horizontalLayout_34.setStretch(3, 1)

        self.verticalLayout_12.addLayout(self.horizontalLayout_34)

        self.horizontalLayout_37 = QHBoxLayout()
        self.horizontalLayout_37.setObjectName(u"horizontalLayout_37")
        self.horizontalSpacer_48 = QSpacerItem(20, 20, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_37.addItem(self.horizontalSpacer_48)

        self.label_3 = QLabel(self.groupBox_4)
        self.label_3.setObjectName(u"label_3")
        self.label_3.setFont(font2)

        self.horizontalLayout_37.addWidget(self.label_3)

        self.default_order_table_label = QLabel(self.groupBox_4)
        self.default_order_table_label.setObjectName(u"default_order_table_label")
        font4 = QFont()
        font4.setPointSize(10)
        font4.setItalic(True)
        self.default_order_table_label.setFont(font4)

        self.horizontalLayout_37.addWidget(self.default_order_table_label)

        self.horizontalSpacer_49 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_37.addItem(self.horizontalSpacer_49)


        self.verticalLayout_12.addLayout(self.horizontalLayout_37)

        self.GetPathChose_2_radioButton = QRadioButton(self.groupBox_4)
        self.GetPathChose_2_radioButton.setObjectName(u"GetPathChose_2_radioButton")
        self.GetPathChose_2_radioButton.setFont(font2)

        self.verticalLayout_12.addWidget(self.GetPathChose_2_radioButton)

        self.horizontalLayout_33 = QHBoxLayout()
        self.horizontalLayout_33.setObjectName(u"horizontalLayout_33")
        self.horizontalSpacer_44 = QSpacerItem(20, 20, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_33.addItem(self.horizontalSpacer_44)

        self.formLayout = QFormLayout()
        self.formLayout.setObjectName(u"formLayout")
        self.get_path_label_5 = QLabel(self.groupBox_4)
        self.get_path_label_5.setObjectName(u"get_path_label_5")
        self.get_path_label_5.setFont(font2)

        self.formLayout.setWidget(0, QFormLayout.ItemRole.LabelRole, self.get_path_label_5)

        self.horizontalLayout_31 = QHBoxLayout()
        self.horizontalLayout_31.setObjectName(u"horizontalLayout_31")
        self.GetFilepath_lineEdit = QLineEdit(self.groupBox_4)
        self.GetFilepath_lineEdit.setObjectName(u"GetFilepath_lineEdit")
        self.GetFilepath_lineEdit.setFont(font2)
        self.GetFilepath_lineEdit.setReadOnly(True)

        self.horizontalLayout_31.addWidget(self.GetFilepath_lineEdit)

        self.GetPathSelecter_pushButton = QPushButton(self.groupBox_4)
        self.GetPathSelecter_pushButton.setObjectName(u"GetPathSelecter_pushButton")
        icon6 = QIcon(QIcon.fromTheme(QIcon.ThemeIcon.FolderNew))
        self.GetPathSelecter_pushButton.setIcon(icon6)

        self.horizontalLayout_31.addWidget(self.GetPathSelecter_pushButton)

        self.horizontalSpacer_43 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_31.addItem(self.horizontalSpacer_43)

        self.horizontalLayout_31.setStretch(0, 2)
        self.horizontalLayout_31.setStretch(2, 1)

        self.formLayout.setLayout(0, QFormLayout.ItemRole.FieldRole, self.horizontalLayout_31)

        self.list_label_5 = QLabel(self.groupBox_4)
        self.list_label_5.setObjectName(u"list_label_5")
        self.list_label_5.setFont(font2)

        self.formLayout.setWidget(1, QFormLayout.ItemRole.LabelRole, self.list_label_5)

        self.horizontalLayout_32 = QHBoxLayout()
        self.horizontalLayout_32.setObjectName(u"horizontalLayout_32")
        self.list_comboBox_5 = QComboBox(self.groupBox_4)
        self.list_comboBox_5.setObjectName(u"list_comboBox_5")
        self.list_comboBox_5.setFont(font2)

        self.horizontalLayout_32.addWidget(self.list_comboBox_5)

        self.horizontalSpacer_42 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_32.addItem(self.horizontalSpacer_42)

        self.horizontalLayout_32.setStretch(0, 1)
        self.horizontalLayout_32.setStretch(1, 1)

        self.formLayout.setLayout(1, QFormLayout.ItemRole.FieldRole, self.horizontalLayout_32)


        self.horizontalLayout_33.addLayout(self.formLayout)


        self.verticalLayout_12.addLayout(self.horizontalLayout_33)


        self.gridLayout_17.addLayout(self.verticalLayout_12, 0, 0, 1, 1)


        self.verticalLayout_13.addWidget(self.groupBox_4)

        self.groupBox_5 = QGroupBox(self.tab_6)
        self.groupBox_5.setObjectName(u"groupBox_5")
        font5 = QFont()
        font5.setPointSize(12)
        font5.setBold(False)
        self.groupBox_5.setFont(font5)
        self.gridLayout_18 = QGridLayout(self.groupBox_5)
        self.gridLayout_18.setObjectName(u"gridLayout_18")
        self.formLayout_2 = QFormLayout()
        self.formLayout_2.setObjectName(u"formLayout_2")
        self.SavePathChose_1_radioButton = QRadioButton(self.groupBox_5)
        self.SavePathChose_1_radioButton.setObjectName(u"SavePathChose_1_radioButton")
        font6 = QFont()
        font6.setPointSize(10)
        font6.setBold(False)
        self.SavePathChose_1_radioButton.setFont(font6)

        self.formLayout_2.setWidget(0, QFormLayout.ItemRole.LabelRole, self.SavePathChose_1_radioButton)

        self.horizontalLayout_36 = QHBoxLayout()
        self.horizontalLayout_36.setObjectName(u"horizontalLayout_36")
        self.default_save_path_lineEdit = QLineEdit(self.groupBox_5)
        self.default_save_path_lineEdit.setObjectName(u"default_save_path_lineEdit")
        self.default_save_path_lineEdit.setFont(font6)
        self.default_save_path_lineEdit.setReadOnly(True)

        self.horizontalLayout_36.addWidget(self.default_save_path_lineEdit)

        self.OpenSaveDir_pushButton_5 = QPushButton(self.groupBox_5)
        self.OpenSaveDir_pushButton_5.setObjectName(u"OpenSaveDir_pushButton_5")
        self.OpenSaveDir_pushButton_5.setFont(font6)
        self.OpenSaveDir_pushButton_5.setIcon(icon1)

        self.horizontalLayout_36.addWidget(self.OpenSaveDir_pushButton_5)

        self.horizontalSpacer_46 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_36.addItem(self.horizontalSpacer_46)

        self.horizontalLayout_36.setStretch(0, 2)
        self.horizontalLayout_36.setStretch(2, 1)

        self.formLayout_2.setLayout(0, QFormLayout.ItemRole.FieldRole, self.horizontalLayout_36)

        self.SavePathChose_2_radioButton = QRadioButton(self.groupBox_5)
        self.SavePathChose_2_radioButton.setObjectName(u"SavePathChose_2_radioButton")
        self.SavePathChose_2_radioButton.setFont(font6)

        self.formLayout_2.setWidget(1, QFormLayout.ItemRole.LabelRole, self.SavePathChose_2_radioButton)

        self.horizontalLayout_35 = QHBoxLayout()
        self.horizontalLayout_35.setObjectName(u"horizontalLayout_35")
        self.save_path_label_5 = QLabel(self.groupBox_5)
        self.save_path_label_5.setObjectName(u"save_path_label_5")
        self.save_path_label_5.setFont(font6)

        self.horizontalLayout_35.addWidget(self.save_path_label_5)

        self.SaveFilepath_lineEdit = QLineEdit(self.groupBox_5)
        self.SaveFilepath_lineEdit.setObjectName(u"SaveFilepath_lineEdit")
        self.SaveFilepath_lineEdit.setFont(font6)
        self.SaveFilepath_lineEdit.setReadOnly(True)

        self.horizontalLayout_35.addWidget(self.SaveFilepath_lineEdit)

        self.SavePathSelecter_pushButton = QPushButton(self.groupBox_5)
        self.SavePathSelecter_pushButton.setObjectName(u"SavePathSelecter_pushButton")
        self.SavePathSelecter_pushButton.setIcon(icon6)

        self.horizontalLayout_35.addWidget(self.SavePathSelecter_pushButton)

        self.horizontalSpacer_47 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_35.addItem(self.horizontalSpacer_47)

        self.horizontalLayout_35.setStretch(1, 2)
        self.horizontalLayout_35.setStretch(3, 1)

        self.formLayout_2.setLayout(1, QFormLayout.ItemRole.FieldRole, self.horizontalLayout_35)


        self.gridLayout_18.addLayout(self.formLayout_2, 0, 0, 1, 1)


        self.verticalLayout_13.addWidget(self.groupBox_5)


        self.verticalLayout_14.addLayout(self.verticalLayout_13)

        self.verticalSpacer_15 = QSpacerItem(20, 40, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Expanding)

        self.verticalLayout_14.addItem(self.verticalSpacer_15)

        self.verticalLayout_11 = QVBoxLayout()
        self.verticalLayout_11.setObjectName(u"verticalLayout_11")
        self.horizontalLayout_30 = QHBoxLayout()
        self.horizontalLayout_30.setObjectName(u"horizontalLayout_30")
        self.horizontalSpacer_40 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_30.addItem(self.horizontalSpacer_40)

        self.LogButton_5 = QPushButton(self.tab_6)
        self.LogButton_5.setObjectName(u"LogButton_5")
        self.LogButton_5.setIcon(icon5)

        self.horizontalLayout_30.addWidget(self.LogButton_5)


        self.verticalLayout_11.addLayout(self.horizontalLayout_30)

        self.ConsoleTextBrowser_5 = QTextBrowser(self.tab_6)
        self.ConsoleTextBrowser_5.setObjectName(u"ConsoleTextBrowser_5")
        self.ConsoleTextBrowser_5.setSizeAdjustPolicy(QAbstractScrollArea.SizeAdjustPolicy.AdjustToContents)

        self.verticalLayout_11.addWidget(self.ConsoleTextBrowser_5)


        self.verticalLayout_14.addLayout(self.verticalLayout_11)

        self.verticalLayout_14.setStretch(0, 2)
        self.verticalLayout_14.setStretch(1, 2)
        self.verticalLayout_14.setStretch(2, 1)
        self.verticalLayout_14.setStretch(3, 15)
        self.verticalLayout_14.setStretch(4, 3)
        self.verticalLayout_14.setStretch(5, 20)

        self.gridLayout_19.addLayout(self.verticalLayout_14, 0, 0, 1, 1)

        self.tabWidget.addTab(self.tab_6, "")
        self.tab_3 = QWidget()
        self.tab_3.setObjectName(u"tab_3")
        self.gridLayout_13 = QGridLayout(self.tab_3)
        self.gridLayout_13.setObjectName(u"gridLayout_13")
        self.verticalLayout_5 = QVBoxLayout()
        self.verticalLayout_5.setObjectName(u"verticalLayout_5")
        self.horizontalLayout_11 = QHBoxLayout()
        self.horizontalLayout_11.setObjectName(u"horizontalLayout_11")
        self.StartButton_2 = QPushButton(self.tab_3)
        self.StartButton_2.setObjectName(u"StartButton_2")
        self.StartButton_2.setFont(font)
        self.StartButton_2.setStyleSheet(u"")
        self.StartButton_2.setIcon(icon)

        self.horizontalLayout_11.addWidget(self.StartButton_2)

        self.PauseCheckBox_2 = QCheckBox(self.tab_3)
        self.PauseCheckBox_2.setObjectName(u"PauseCheckBox_2")
        self.PauseCheckBox_2.setEnabled(False)

        self.horizontalLayout_11.addWidget(self.PauseCheckBox_2)

        self.horizontalSpacer_12 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_11.addItem(self.horizontalSpacer_12)

        self.ToReportDirButton_2 = QPushButton(self.tab_3)
        self.ToReportDirButton_2.setObjectName(u"ToReportDirButton_2")
        self.ToReportDirButton_2.setIcon(icon1)
        self.ToReportDirButton_2.setIconSize(QSize(18, 15))

        self.horizontalLayout_11.addWidget(self.ToReportDirButton_2)


        self.verticalLayout_5.addLayout(self.horizontalLayout_11)

        self.verticalSpacer_3 = QSpacerItem(20, 13, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Minimum)

        self.verticalLayout_5.addItem(self.verticalSpacer_3)

        self.gridLayout_6 = QGridLayout()
        self.gridLayout_6.setObjectName(u"gridLayout_6")
        self.horizontalSpacer_13 = QSpacerItem(20, 20, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Minimum)

        self.gridLayout_6.addItem(self.horizontalSpacer_13, 1, 0, 1, 1)

        self.horizontalSpacer_15 = QSpacerItem(20, 20, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Minimum)

        self.gridLayout_6.addItem(self.horizontalSpacer_15, 1, 4, 1, 1)

        self.horizontalLayout_15 = QHBoxLayout()
        self.horizontalLayout_15.setObjectName(u"horizontalLayout_15")
        self.CatalogUpdateTimeLabel_2 = QLabel(self.tab_3)
        self.CatalogUpdateTimeLabel_2.setObjectName(u"CatalogUpdateTimeLabel_2")
        self.CatalogUpdateTimeLabel_2.setFont(font1)
        self.CatalogUpdateTimeLabel_2.setAlignment(Qt.AlignmentFlag.AlignCenter)

        self.horizontalLayout_15.addWidget(self.CatalogUpdateTimeLabel_2)

        self.horizontalSpacer_22 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_15.addItem(self.horizontalSpacer_22)

        self.CatalogUpdateTimeTableUpdateButton_2 = QPushButton(self.tab_3)
        self.CatalogUpdateTimeTableUpdateButton_2.setObjectName(u"CatalogUpdateTimeTableUpdateButton_2")
        icon7 = QIcon(QIcon.fromTheme(QIcon.ThemeIcon.ViewRestore))
        self.CatalogUpdateTimeTableUpdateButton_2.setIcon(icon7)

        self.horizontalLayout_15.addWidget(self.CatalogUpdateTimeTableUpdateButton_2)


        self.gridLayout_6.addLayout(self.horizontalLayout_15, 0, 1, 1, 1)

        self.horizontalSpacer_14 = QSpacerItem(30, 20, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Minimum)

        self.gridLayout_6.addItem(self.horizontalSpacer_14, 1, 2, 1, 1)

        self.CurrencyTableView_2 = QTableView(self.tab_3)
        self.CurrencyTableView_2.setObjectName(u"CurrencyTableView_2")

        self.gridLayout_6.addWidget(self.CurrencyTableView_2, 1, 3, 1, 1)

        self.CatalogUpdateTimeTableView_2 = QTableView(self.tab_3)
        self.CatalogUpdateTimeTableView_2.setObjectName(u"CatalogUpdateTimeTableView_2")

        self.gridLayout_6.addWidget(self.CatalogUpdateTimeTableView_2, 1, 1, 1, 1)

        self.horizontalLayout_16 = QHBoxLayout()
        self.horizontalLayout_16.setObjectName(u"horizontalLayout_16")
        self.CurrencyLabel_2 = QLabel(self.tab_3)
        self.CurrencyLabel_2.setObjectName(u"CurrencyLabel_2")
        self.CurrencyLabel_2.setFont(font1)
        self.CurrencyLabel_2.setAlignment(Qt.AlignmentFlag.AlignCenter)

        self.horizontalLayout_16.addWidget(self.CurrencyLabel_2)

        self.horizontalSpacer_23 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_16.addItem(self.horizontalSpacer_23)

        self.CurrencyTableUpdateButton_2 = QPushButton(self.tab_3)
        self.CurrencyTableUpdateButton_2.setObjectName(u"CurrencyTableUpdateButton_2")
        self.CurrencyTableUpdateButton_2.setIcon(icon7)

        self.horizontalLayout_16.addWidget(self.CurrencyTableUpdateButton_2)


        self.gridLayout_6.addLayout(self.horizontalLayout_16, 0, 3, 1, 1)

        self.CatalogUpdateTime_TimeLabel2 = QLabel(self.tab_3)
        self.CatalogUpdateTime_TimeLabel2.setObjectName(u"CatalogUpdateTime_TimeLabel2")

        self.gridLayout_6.addWidget(self.CatalogUpdateTime_TimeLabel2, 2, 1, 1, 1)

        self.CurrencyTable_TimeLabel2 = QLabel(self.tab_3)
        self.CurrencyTable_TimeLabel2.setObjectName(u"CurrencyTable_TimeLabel2")

        self.gridLayout_6.addWidget(self.CurrencyTable_TimeLabel2, 2, 3, 1, 1)

        self.gridLayout_6.setColumnStretch(0, 3)
        self.gridLayout_6.setColumnStretch(1, 10)
        self.gridLayout_6.setColumnStretch(2, 3)
        self.gridLayout_6.setColumnStretch(3, 10)
        self.gridLayout_6.setColumnStretch(4, 3)

        self.verticalLayout_5.addLayout(self.gridLayout_6)

        self.verticalSpacer_6 = QSpacerItem(20, 13, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Minimum)

        self.verticalLayout_5.addItem(self.verticalSpacer_6)

        self.gridLayout_10 = QGridLayout()
        self.gridLayout_10.setObjectName(u"gridLayout_10")
        self.horizontalLayout_12 = QHBoxLayout()
        self.horizontalLayout_12.setObjectName(u"horizontalLayout_12")
        self.horizontalSpacer_16 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_12.addItem(self.horizontalSpacer_16)

        self.LogButton_2 = QPushButton(self.tab_3)
        self.LogButton_2.setObjectName(u"LogButton_2")
        self.LogButton_2.setIcon(icon5)

        self.horizontalLayout_12.addWidget(self.LogButton_2)


        self.gridLayout_10.addLayout(self.horizontalLayout_12, 0, 0, 1, 1)

        self.horizontalSpacer_19 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.gridLayout_10.addItem(self.horizontalSpacer_19, 0, 1, 1, 1)

        self.ConsoleTextBrowser_2 = QTextBrowser(self.tab_3)
        self.ConsoleTextBrowser_2.setObjectName(u"ConsoleTextBrowser_2")
        self.ConsoleTextBrowser_2.setSizeAdjustPolicy(QAbstractScrollArea.SizeAdjustPolicy.AdjustToContents)

        self.gridLayout_10.addWidget(self.ConsoleTextBrowser_2, 1, 0, 1, 1)

        self.verticalLayout_3 = QVBoxLayout()
        self.verticalLayout_3.setObjectName(u"verticalLayout_3")
        self.groupBox = QGroupBox(self.tab_3)
        self.groupBox.setObjectName(u"groupBox")
        self.gridLayout_8 = QGridLayout(self.groupBox)
        self.gridLayout_8.setObjectName(u"gridLayout_8")
        self.BasePriceTimeEdit_2 = QTimeEdit(self.groupBox)
        self.BasePriceTimeEdit_2.setObjectName(u"BasePriceTimeEdit_2")

        self.gridLayout_8.addWidget(self.BasePriceTimeEdit_2, 0, 1, 1, 1)

        self.CreateBasePriceButton_2 = QPushButton(self.groupBox)
        self.CreateBasePriceButton_2.setObjectName(u"CreateBasePriceButton_2")

        self.gridLayout_8.addWidget(self.CreateBasePriceButton_2, 0, 2, 1, 1)

        self.BasePriceLabel_2 = QLabel(self.groupBox)
        self.BasePriceLabel_2.setObjectName(u"BasePriceLabel_2")
        self.BasePriceLabel_2.setFont(font2)

        self.gridLayout_8.addWidget(self.BasePriceLabel_2, 0, 0, 1, 1)

        self.CreateMassOffersButton_2 = QPushButton(self.groupBox)
        self.CreateMassOffersButton_2.setObjectName(u"CreateMassOffersButton_2")

        self.gridLayout_8.addWidget(self.CreateMassOffersButton_2, 1, 2, 1, 1)

        self.MassOffersTimeEdit_2 = QTimeEdit(self.groupBox)
        self.MassOffersTimeEdit_2.setObjectName(u"MassOffersTimeEdit_2")

        self.gridLayout_8.addWidget(self.MassOffersTimeEdit_2, 1, 1, 1, 1)

        self.MassOffersLabel_2 = QLabel(self.groupBox)
        self.MassOffersLabel_2.setObjectName(u"MassOffersLabel_2")
        self.MassOffersLabel_2.setFont(font2)

        self.gridLayout_8.addWidget(self.MassOffersLabel_2, 1, 0, 1, 1)

        self.OpenBasePriceButton_2 = QPushButton(self.groupBox)
        self.OpenBasePriceButton_2.setObjectName(u"OpenBasePriceButton_2")

        self.gridLayout_8.addWidget(self.OpenBasePriceButton_2, 0, 3, 1, 1)

        self.OpenMassOffersButton_2 = QPushButton(self.groupBox)
        self.OpenMassOffersButton_2.setObjectName(u"OpenMassOffersButton_2")

        self.gridLayout_8.addWidget(self.OpenMassOffersButton_2, 1, 3, 1, 1)


        self.verticalLayout_3.addWidget(self.groupBox)

        self.horizontalLayout_13 = QHBoxLayout()
        self.horizontalLayout_13.setObjectName(u"horizontalLayout_13")
        self.horizontalSpacer_17 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_13.addItem(self.horizontalSpacer_17)

        self.TimeSaveButton_2 = QPushButton(self.tab_3)
        self.TimeSaveButton_2.setObjectName(u"TimeSaveButton_2")
        icon8 = QIcon(QIcon.fromTheme(QIcon.ThemeIcon.DocumentSave))
        self.TimeSaveButton_2.setIcon(icon8)

        self.horizontalLayout_13.addWidget(self.TimeSaveButton_2)

        self.horizontalSpacer_18 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_13.addItem(self.horizontalSpacer_18)


        self.verticalLayout_3.addLayout(self.horizontalLayout_13)

        self.verticalSpacer_11 = QSpacerItem(20, 13, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Minimum)

        self.verticalLayout_3.addItem(self.verticalSpacer_11)

        self.groupBox_3 = QGroupBox(self.tab_3)
        self.groupBox_3.setObjectName(u"groupBox_3")
        self.gridLayout_9 = QGridLayout(self.groupBox_3)
        self.gridLayout_9.setObjectName(u"gridLayout_9")
        self.Update3_0_Condition_timeEdit_2 = QTimeEdit(self.groupBox_3)
        self.Update3_0_Condition_timeEdit_2.setObjectName(u"Update3_0_Condition_timeEdit_2")

        self.gridLayout_9.addWidget(self.Update3_0_Condition_timeEdit_2, 0, 1, 1, 1)

        self.Update3_0_ConditionSaveButton_2 = QPushButton(self.groupBox_3)
        self.Update3_0_ConditionSaveButton_2.setObjectName(u"Update3_0_ConditionSaveButton_2")

        self.gridLayout_9.addWidget(self.Update3_0_ConditionSaveButton_2, 0, 2, 1, 1)

        self.Update3_0_ConditionLabel_2 = QLabel(self.groupBox_3)
        self.Update3_0_ConditionLabel_2.setObjectName(u"Update3_0_ConditionLabel_2")
        self.Update3_0_ConditionLabel_2.setFont(font2)

        self.gridLayout_9.addWidget(self.Update3_0_ConditionLabel_2, 0, 0, 1, 1)


        self.verticalLayout_3.addWidget(self.groupBox_3)

        self.verticalSpacer_4 = QSpacerItem(20, 13, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Minimum)

        self.verticalLayout_3.addItem(self.verticalSpacer_4)

        self.groupBox_2 = QGroupBox(self.tab_3)
        self.groupBox_2.setObjectName(u"groupBox_2")
        self.gridLayout_7 = QGridLayout(self.groupBox_2)
        self.gridLayout_7.setObjectName(u"gridLayout_7")
        self.ResetMailReporButton_2 = QPushButton(self.groupBox_2)
        self.ResetMailReporButton_2.setObjectName(u"ResetMailReporButton_2")

        self.gridLayout_7.addWidget(self.ResetMailReporButton_2, 2, 2, 1, 1)

        self.OpenPriceStatusButton_2 = QPushButton(self.groupBox_2)
        self.OpenPriceStatusButton_2.setObjectName(u"OpenPriceStatusButton_2")

        self.gridLayout_7.addWidget(self.OpenPriceStatusButton_2, 1, 3, 1, 1)

        self.CreatePriceStatusButton_2 = QPushButton(self.groupBox_2)
        self.CreatePriceStatusButton_2.setObjectName(u"CreatePriceStatusButton_2")

        self.gridLayout_7.addWidget(self.CreatePriceStatusButton_2, 1, 1, 1, 1)

        self.PriceStatusLabel_2 = QLabel(self.groupBox_2)
        self.PriceStatusLabel_2.setObjectName(u"PriceStatusLabel_2")
        self.PriceStatusLabel_2.setFont(font2)

        self.gridLayout_7.addWidget(self.PriceStatusLabel_2, 1, 0, 1, 1)

        self.CreateMailReporButton_2 = QPushButton(self.groupBox_2)
        self.CreateMailReporButton_2.setObjectName(u"CreateMailReporButton_2")

        self.gridLayout_7.addWidget(self.CreateMailReporButton_2, 2, 1, 1, 1)

        self.OpenMailReporButton_2 = QPushButton(self.groupBox_2)
        self.OpenMailReporButton_2.setObjectName(u"OpenMailReporButton_2")

        self.gridLayout_7.addWidget(self.OpenMailReporButton_2, 2, 3, 1, 1)

        self.ResetPriceStatusButton_2 = QPushButton(self.groupBox_2)
        self.ResetPriceStatusButton_2.setObjectName(u"ResetPriceStatusButton_2")

        self.gridLayout_7.addWidget(self.ResetPriceStatusButton_2, 1, 2, 1, 1)

        self.MailReportLabel_2 = QLabel(self.groupBox_2)
        self.MailReportLabel_2.setObjectName(u"MailReportLabel_2")
        self.MailReportLabel_2.setFont(font2)

        self.gridLayout_7.addWidget(self.MailReportLabel_2, 2, 0, 1, 1)


        self.verticalLayout_3.addWidget(self.groupBox_2)

        self.verticalSpacer_10 = QSpacerItem(20, 17, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Minimum)

        self.verticalLayout_3.addItem(self.verticalSpacer_10)

        self.horizontalLayout_23 = QHBoxLayout()
        self.horizontalLayout_23.setObjectName(u"horizontalLayout_23")
        self.horizontalSpacer_24 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_23.addItem(self.horizontalSpacer_24)

        self.CreateTotalCsv_2 = QPushButton(self.tab_3)
        self.CreateTotalCsv_2.setObjectName(u"CreateTotalCsv_2")

        self.horizontalLayout_23.addWidget(self.CreateTotalCsv_2)

        self.horizontalSpacer_31 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_23.addItem(self.horizontalSpacer_31)


        self.verticalLayout_3.addLayout(self.horizontalLayout_23)

        self.TotalCountLabel_2 = QLabel(self.tab_3)
        self.TotalCountLabel_2.setObjectName(u"TotalCountLabel_2")
        self.TotalCountLabel_2.setFont(font)
        self.TotalCountLabel_2.setAlignment(Qt.AlignmentFlag.AlignCenter)

        self.verticalLayout_3.addWidget(self.TotalCountLabel_2)

        self.verticalSpacer_7 = QSpacerItem(20, 17, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Minimum)

        self.verticalLayout_3.addItem(self.verticalSpacer_7)

        self.horizontalLayout_14 = QHBoxLayout()
        self.horizontalLayout_14.setObjectName(u"horizontalLayout_14")
        self.horizontalSpacer_20 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_14.addItem(self.horizontalSpacer_20)

        self.ResetDBButton_2 = QPushButton(self.tab_3)
        self.ResetDBButton_2.setObjectName(u"ResetDBButton_2")

        self.horizontalLayout_14.addWidget(self.ResetDBButton_2)

        self.AddDBButton_2 = QPushButton(self.tab_3)
        self.AddDBButton_2.setObjectName(u"AddDBButton_2")

        self.horizontalLayout_14.addWidget(self.AddDBButton_2)

        self.horizontalSpacer_21 = QSpacerItem(40, 20, QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Minimum)

        self.horizontalLayout_14.addItem(self.horizontalSpacer_21)


        self.verticalLayout_3.addLayout(self.horizontalLayout_14)

        self.verticalSpacer_5 = QSpacerItem(20, 40, QSizePolicy.Policy.Minimum, QSizePolicy.Policy.Expanding)

        self.verticalLayout_3.addItem(self.verticalSpacer_5)


        self.gridLayout_10.addLayout(self.verticalLayout_3, 1, 1, 1, 1)

        self.gridLayout_10.setColumnStretch(0, 7)
        self.gridLayout_10.setColumnStretch(1, 3)

        self.verticalLayout_5.addLayout(self.gridLayout_10)

        self.verticalLayout_5.setStretch(0, 3)
        self.verticalLayout_5.setStretch(1, 1)
        self.verticalLayout_5.setStretch(2, 10)
        self.verticalLayout_5.setStretch(3, 1)
        self.verticalLayout_5.setStretch(4, 25)

        self.gridLayout_13.addLayout(self.verticalLayout_5, 0, 0, 1, 1)

        self.tabWidget.addTab(self.tab_3, "")

        self.gridLayout.addWidget(self.tabWidget, 0, 0, 1, 1)

        MainWindow.setCentralWidget(self.centralwidget)
        self.menubar = QMenuBar(MainWindow)
        self.menubar.setObjectName(u"menubar")
        self.menubar.setGeometry(QRect(0, 0, 1113, 22))
        MainWindow.setMenuBar(self.menubar)
        self.statusbar = QStatusBar(MainWindow)
        self.statusbar.setObjectName(u"statusbar")
        MainWindow.setStatusBar(self.statusbar)

        self.retranslateUi(MainWindow)

        self.tabWidget.setCurrentIndex(5)


        QMetaObject.connectSlotsByName(MainWindow)
    # setupUi

    def retranslateUi(self, MainWindow):
        MainWindow.setWindowTitle(QCoreApplication.translate("MainWindow", u"MainWindow", None))
        self.StartButton_0.setText(QCoreApplication.translate("MainWindow", u"\u0417\u0430\u043f\u0443\u0441\u043a", None))
        self.PauseCheckBox_0.setText(QCoreApplication.translate("MainWindow", u"\u041f\u0430\u0443\u0437\u0430", None))
        self.ToMailFilesDirButton_0.setText(QCoreApplication.translate("MainWindow", u"\u041f\u0435\u0440\u0435\u0439\u0442\u0438 \u0432 \u043f\u0430\u043f\u043a\u0443 \u0441 \u043f\u0440\u0430\u0439\u0441\u0430\u043c\u0438", None))
        self.TableLabel_0.setText(QCoreApplication.translate("MainWindow", u"\u0422\u0430\u0431\u043b\u0438\u0446\u0430 \u0441 \u043d\u0435\u0441\u043e\u0445\u0440\u0430\u043d\u0451\u043d\u043d\u044b\u043c\u0438 \u043f\u0440\u0430\u0439\u0441\u0430\u043c\u0438:", None))
        self.UpdateReportButton_0.setText(QCoreApplication.translate("MainWindow", u"\u041e\u0431\u043d\u043e\u0432\u0438\u0442\u044c \u043e\u0442\u0447\u0451\u0442", None))
        self.ResetMailReportUnloadedButton_0.setText(QCoreApplication.translate("MainWindow", u"\u041e\u0431\u043d\u0443\u043b\u0438\u0442\u044c \u043e\u0442\u0447\u0451\u0442", None))
        self.ResetMailReportButton_0.setText(QCoreApplication.translate("MainWindow", u"\u041e\u0431\u043d\u0443\u043b\u0438\u0442\u044c \u0438\u043d\u0444\u043e\u0440\u043c\u0430\u0446\u0438\u044e \u043e \u043f\u0438\u0441\u044c\u043c\u0430\u0445 \u0432 \u0411\u0414", None))
        self.OpenReportButton_0.setText(QCoreApplication.translate("MainWindow", u"\u041e\u0442\u043a\u0440\u044b\u0442\u044c \u043e\u0442\u0447\u0451\u0442", None))
        self.ToMailReportDirButton_0.setText(QCoreApplication.translate("MainWindow", u"\u041f\u0435\u0440\u0435\u0439\u0442\u0438 \u0432 \u043f\u0430\u043f\u043a\u0443 \u0441 \u043e\u0442\u0447\u0451\u0442\u043e\u043c", None))
        self.Label_0.setText(QCoreApplication.translate("MainWindow", u"\u0412\u0440\u0435\u043c\u044f \u043f\u043e\u0441\u043b\u0435\u0434\u043d\u0435\u0433\u043e \u043e\u0431\u043d\u043e\u0432\u043b\u0435\u043d\u0438\u044f \u043e\u0442\u0447\u0451\u0442\u0430:", None))
        self.TimeOfLastReportUpdatelabel_0.setText(QCoreApplication.translate("MainWindow", u"-", None))
#if QT_CONFIG(tooltip)
        self.LogButton_0.setToolTip("")
#endif // QT_CONFIG(tooltip)
#if QT_CONFIG(whatsthis)
        self.LogButton_0.setWhatsThis("")
#endif // QT_CONFIG(whatsthis)
        self.LogButton_0.setText("")
#if QT_CONFIG(shortcut)
        self.LogButton_0.setShortcut("")
#endif // QT_CONFIG(shortcut)
#if QT_CONFIG(tooltip)
        self.ConsoleTextBrowser_0.setToolTip("")
#endif // QT_CONFIG(tooltip)
        self.tabWidget.setTabText(self.tabWidget.indexOf(self.tab_2), QCoreApplication.translate("MainWindow", u"\u041f\u043e\u0447\u0442\u0430", None))
        self.StartButton_1.setText(QCoreApplication.translate("MainWindow", u"\u0417\u0430\u043f\u0443\u0441\u043a", None))
        self.PauseCheckBox_1.setText(QCoreApplication.translate("MainWindow", u"\u041f\u0430\u0443\u0437\u0430", None))
        self.label.setText(QCoreApplication.translate("MainWindow", u"\u041c\u0438\u043d. \u0440\u0430\u0437\u043c\u0435\u0440 \u0444\u0430\u0439\u043b\u0430 \u0434\u043b\u044f \u043e\u0431\u0440\u0430\u0431\u043e\u0442\u043a\u0435 \u0432 \u0434\u043e\u043f. \u043f\u043e\u0442\u043e\u043a\u0435 (\u041c\u0411):", None))
        self.MB_SaveButton_1.setText(QCoreApplication.translate("MainWindow", u"\u0421\u043e\u0445\u0440\u0430\u043d\u0438\u0442\u044c", None))
        self.ToFilesDirButton_1.setText(QCoreApplication.translate("MainWindow", u"\u041f\u0435\u0440\u0435\u0439\u0442\u0438 \u0432 \u043f\u0430\u043f\u043a\u0443 \u0441 \u043f\u0440\u0430\u0439\u0441\u0430\u043c\u0438", None))
        self.ThreadLabel_1_1.setText(QCoreApplication.translate("MainWindow", u"1", None))
        self.ThreadLabel_2_1.setText(QCoreApplication.translate("MainWindow", u"2", None))
        self.ThreadLabel_3_1.setText(QCoreApplication.translate("MainWindow", u"3", None))
        self.LogButton_1.setText("")
        self.NotMatchedLabel_1.setText(QCoreApplication.translate("MainWindow", u"\u0421\u0442\u0430\u0442\u0443\u0441 \u043f\u0440\u0430\u0439\u0441\u043e\u0432:", None))
        self.Label_1.setText(QCoreApplication.translate("MainWindow", u"\u0412\u0440\u0435\u043c\u044f \u043f\u043e\u0441\u043b\u0435\u0434\u043d\u0435\u0433\u043e \u043e\u0431\u043d\u043e\u0432\u043b\u0435\u043d\u0438\u044f \u043e\u0442\u0447\u0451\u0442\u0430:", None))
        self.TimeOfLastReportUpdatelabel_1.setText(QCoreApplication.translate("MainWindow", u"-", None))
        self.OpenReportButton_1.setText(QCoreApplication.translate("MainWindow", u"\u041e\u0442\u043a\u0440\u044b\u0442\u044c \u043e\u0442\u0447\u0451\u0442", None))
        self.ToReportDirButton_1.setText(QCoreApplication.translate("MainWindow", u"\u041f\u0435\u0440\u0435\u0439\u0442\u0438 \u0432 \u043f\u0430\u043f\u043a\u0443 \u0441 \u043e\u0442\u0447\u0451\u0442\u043e\u043c", None))
        self.UpdateReportButton_1.setText(QCoreApplication.translate("MainWindow", u"\u041e\u0431\u043d\u043e\u0432\u0438\u0442\u044c \u043e\u0442\u0447\u0451\u0442", None))
        self.ResetPriceReportButton_1.setText(QCoreApplication.translate("MainWindow", u"\u041e\u0431\u043d\u0443\u043b\u0438\u0442\u044c \u043e\u0442\u0447\u0451\u0442", None))
        self.progressBar_1.setFormat(QCoreApplication.translate("MainWindow", u"%p%", None))
        self.ProgressLabel_1.setText(QCoreApplication.translate("MainWindow", u"0/0", None))
        self.TotalTimeLabel.setText(QCoreApplication.translate("MainWindow", u"[0:00:00]", None))
        self.progressBar_1_1.setFormat(QCoreApplication.translate("MainWindow", u"%p%", None))
        self.ProgressLabel_1_1.setText(QCoreApplication.translate("MainWindow", u"0/0", None))
        self.TotalTimeLabel_1_1.setText(QCoreApplication.translate("MainWindow", u"[0:00:00]", None))
        self.progressBar_1_2.setFormat(QCoreApplication.translate("MainWindow", u"%p%", None))
        self.ProgressLabel_1_2.setText(QCoreApplication.translate("MainWindow", u"0/0", None))
        self.TotalTimeLabel_1_2.setText(QCoreApplication.translate("MainWindow", u"[0:00:00]", None))
        self.tabWidget.setTabText(self.tabWidget.indexOf(self.tab), QCoreApplication.translate("MainWindow", u"\u0421\u0442\u0430\u043d\u0434\u0430\u0440\u0442\u0438\u0437\u0430\u0446\u0438\u044f", None))
        self.StartButton_3.setText(QCoreApplication.translate("MainWindow", u"\u0417\u0430\u043f\u0443\u0441\u043a", None))
        self.PauseCheckBox_3.setText(QCoreApplication.translate("MainWindow", u"\u041f\u0430\u0443\u0437\u0430", None))
        self.label_2.setText(QCoreApplication.translate("MainWindow", u"\u041c\u0438\u043d. \u0440\u0430\u0437\u043c\u0435\u0440 \u0444\u0430\u0439\u043b\u0430 \u0434\u043b\u044f \u043e\u0431\u0440\u0430\u0431\u043e\u0442\u043a\u0435 \u0432 \u0434\u043e\u043f. \u043f\u043e\u0442\u043e\u043a\u0435 (\u041c\u0411):", None))
        self.MB_SaveButton_2.setText(QCoreApplication.translate("MainWindow", u"\u0421\u043e\u0445\u0440\u0430\u043d\u0438\u0442\u044c", None))
        self.ToFilesDirButton_3.setText(QCoreApplication.translate("MainWindow", u"\u041f\u0435\u0440\u0435\u0439\u0442\u0438 \u0432 \u043f\u0430\u043f\u043a\u0443 \u0441 \u043f\u0440\u0430\u0439\u0441\u0430\u043c\u0438", None))
        self.ThreadLabel_1_3.setText(QCoreApplication.translate("MainWindow", u"1", None))
        self.ThreadLabel_2_3.setText(QCoreApplication.translate("MainWindow", u"2", None))
        self.LogButton_3.setText("")
        self.Label_3.setText(QCoreApplication.translate("MainWindow", u"\u0412\u0440\u0435\u043c\u044f \u043f\u043e\u0441\u043b\u0435\u0434\u043d\u0435\u0433\u043e \u043e\u0431\u043d\u043e\u0432\u043b\u0435\u043d\u0438\u044f \u043e\u0442\u0447\u0451\u0442\u0430:", None))
        self.TimeOfLastReportUpdatelabel_3.setText(QCoreApplication.translate("MainWindow", u"-", None))
        self.OpenReportButton_3.setText(QCoreApplication.translate("MainWindow", u"\u041e\u0442\u043a\u0440\u044b\u0442\u044c \u043e\u0442\u0447\u0451\u0442", None))
        self.ToReportDirButton_3.setText(QCoreApplication.translate("MainWindow", u"\u041f\u0435\u0440\u0435\u0439\u0442\u0438 \u0432 \u043f\u0430\u043f\u043a\u0443 \u0441 \u043e\u0442\u0447\u0451\u0442\u043e\u043c", None))
        self.UpdateReportButton_3.setText(QCoreApplication.translate("MainWindow", u"\u041e\u0431\u043d\u043e\u0432\u0438\u0442\u044c \u043e\u0442\u0447\u0451\u0442", None))
        self.ResetPriceReportButton_3.setText(QCoreApplication.translate("MainWindow", u"\u041e\u0431\u043d\u0443\u043b\u0438\u0442\u044c \u043e\u0442\u0447\u0451\u0442", None))
        self.progressBar_3.setFormat(QCoreApplication.translate("MainWindow", u"%p%", None))
        self.ProgressLabel_3.setText(QCoreApplication.translate("MainWindow", u"0/0", None))
        self.TotalTimeLabel_3.setText(QCoreApplication.translate("MainWindow", u"[0:00:00]", None))
        self.progressBar_3_1.setFormat(QCoreApplication.translate("MainWindow", u"%p%", None))
        self.ProgressLabel_3_1.setText(QCoreApplication.translate("MainWindow", u"0/0", None))
        self.TotalTimeLabel_3_1.setText(QCoreApplication.translate("MainWindow", u"[0:00:00]", None))
        self.NotMatchedLabel_3.setText(QCoreApplication.translate("MainWindow", u"\u0421\u0442\u0430\u0442\u0443\u0441 \u043f\u0440\u0430\u0439\u0441\u043e\u0432:", None))
        self.tabWidget.setTabText(self.tabWidget.indexOf(self.tab_4), QCoreApplication.translate("MainWindow", u"\u041e\u0431\u0440\u0430\u0431\u043e\u0442\u043a\u0430", None))
        self.StartButton_4.setText(QCoreApplication.translate("MainWindow", u"\u0417\u0430\u043f\u0443\u0441\u043a", None))
        self.PauseCheckBox_4.setText(QCoreApplication.translate("MainWindow", u"\u041f\u0430\u0443\u0437\u0430", None))
        self.SendCheckBox_4.setText(QCoreApplication.translate("MainWindow", u"\u0424\u043e\u0440\u043c\u0438\u0440\u043e\u0432\u0430\u0442\u044c, \u043d\u043e \u043d\u0435 \u043e\u0442\u043f\u0440\u0430\u0432\u043b\u044f\u0442\u044c", None))
        self.ToFilesDirButton_4.setText(QCoreApplication.translate("MainWindow", u"\u041f\u0435\u0440\u0435\u0439\u0442\u0438 \u0432 \u043f\u0430\u043f\u043a\u0443 \u0441 \u043f\u0440\u0430\u0439\u0441\u0430\u043c\u0438", None))
        self.ThreadLabel_1_4.setText(QCoreApplication.translate("MainWindow", u"1", None))
        self.ThreadLabel_2_4.setText(QCoreApplication.translate("MainWindow", u"2", None))
        self.LogButton_4.setText("")
        self.NotMatchedLabel_4.setText(QCoreApplication.translate("MainWindow", u"\u0421\u0442\u0430\u0442\u0443\u0441 \u043f\u0440\u0430\u0439\u0441\u043e\u0432:", None))
        self.progressBar_4.setFormat(QCoreApplication.translate("MainWindow", u"%p%", None))
        self.ProgressLabel_4.setText(QCoreApplication.translate("MainWindow", u"0/0", None))
        self.TotalTimeLabel_4.setText(QCoreApplication.translate("MainWindow", u"[0:00:00]", None))
        self.ProgressLabel_4_1.setText(QCoreApplication.translate("MainWindow", u"0/0", None))
        self.TotalTimeLabel_4_1.setText(QCoreApplication.translate("MainWindow", u"[0:00:00]", None))
        self.Label_4.setText(QCoreApplication.translate("MainWindow", u"\u0412\u0440\u0435\u043c\u044f \u043f\u043e\u0441\u043b\u0435\u0434\u043d\u0435\u0433\u043e \u043e\u0431\u043d\u043e\u0432\u043b\u0435\u043d\u0438\u044f \u043e\u0442\u0447\u0451\u0442\u0430:", None))
        self.TimeOfLastReportUpdatelabel_4.setText(QCoreApplication.translate("MainWindow", u"-", None))
        self.OpenReportButton_4.setText(QCoreApplication.translate("MainWindow", u"\u041e\u0442\u043a\u0440\u044b\u0442\u044c \u043e\u0442\u0447\u0451\u0442", None))
        self.ToReportDirButton_4.setText(QCoreApplication.translate("MainWindow", u"\u041f\u0435\u0440\u0435\u0439\u0442\u0438 \u0432 \u043f\u0430\u043f\u043a\u0443 \u0441 \u043e\u0442\u0447\u0451\u0442\u043e\u043c", None))
        self.UpdateReportButton_4.setText(QCoreApplication.translate("MainWindow", u"\u041e\u0431\u043d\u043e\u0432\u0438\u0442\u044c \u043e\u0442\u0447\u0451\u0442", None))
        self.ResetPriceReportButton_4.setText(QCoreApplication.translate("MainWindow", u"\u041e\u0431\u043d\u0443\u043b\u0438\u0442\u044c \u043e\u0442\u0447\u0451\u0442", None))
        self.tabWidget.setTabText(self.tabWidget.indexOf(self.tab_5), QCoreApplication.translate("MainWindow", u"\u0420\u0430\u0441\u0441\u044b\u043b\u043a\u0430", None))
        self.CreateButton_5.setText(QCoreApplication.translate("MainWindow", u"\u0421\u0444\u043e\u0440\u043c\u0438\u0440\u043e\u0432\u0430\u0442\u044c", None))
        self.NeedToSend_checkBox_5.setText(QCoreApplication.translate("MainWindow", u"\u0421\u0444\u043e\u0440\u043c\u0438\u0440\u043e\u0432\u0430\u0442\u044c \u0431\u0435\u0437 \u043e\u0442\u043f\u0440\u0430\u0432\u043a\u0438", None))
        self.morning_checkBox.setText(QCoreApplication.translate("MainWindow", u"\u0443\u0442\u0440\u043e", None))
        self.evening_checkBox.setText(QCoreApplication.translate("MainWindow", u"evening", None))
        self.groupBox_4.setTitle(QCoreApplication.translate("MainWindow", u"\u0417\u0430\u0433\u0440\u0443\u0437\u0438\u0442\u044c \u0438\u0437", None))
        self.GetPathChose_1_radioButton.setText(QCoreApplication.translate("MainWindow", u"\u0424\u0430\u0439\u043b \u043f\u043e-\u0443\u043c\u043e\u043b\u0447\u0430\u043d\u0438\u044e:", None))
        self.OpenGetDir_pushButton_5.setText("")
        self.label_3.setText(QCoreApplication.translate("MainWindow", u"\u0422\u0430\u0431\u043b\u0438\u0446\u0430:", None))
        self.default_order_table_label.setText(QCoreApplication.translate("MainWindow", u"\u041d\u0430\u0437\u0432\u0430\u043d\u0438\u0435 \u0442\u0430\u0431\u043b\u0438\u0446\u044b", None))
        self.GetPathChose_2_radioButton.setText(QCoreApplication.translate("MainWindow", u"\u0414\u0440\u0443\u0433\u043e\u0439 \u0444\u0430\u0439\u043b:", None))
        self.get_path_label_5.setText(QCoreApplication.translate("MainWindow", u"\u0424\u0430\u0439\u043b:", None))
        self.GetPathSelecter_pushButton.setText("")
        self.list_label_5.setText(QCoreApplication.translate("MainWindow", u"\u0422\u0430\u0431\u043b\u0438\u0446\u0430:", None))
        self.groupBox_5.setTitle(QCoreApplication.translate("MainWindow", u"\u0421\u043e\u0445\u0440\u0430\u043d\u0438\u0442\u044c \u0432", None))
        self.SavePathChose_1_radioButton.setText(QCoreApplication.translate("MainWindow", u"\u041f\u0443\u0442\u044c \u043f\u043e-\u0443\u043c\u043e\u043b\u0447\u0430\u043d\u0438\u044e:", None))
        self.OpenSaveDir_pushButton_5.setText("")
        self.SavePathChose_2_radioButton.setText(QCoreApplication.translate("MainWindow", u"\u0414\u0440\u0443\u0433\u043e\u0439 \u043f\u0443\u0442\u044c:", None))
        self.save_path_label_5.setText(QCoreApplication.translate("MainWindow", u"\u041f\u0443\u0442\u044c:", None))
        self.SavePathSelecter_pushButton.setText("")
        self.LogButton_5.setText("")
        self.tabWidget.setTabText(self.tabWidget.indexOf(self.tab_6), QCoreApplication.translate("MainWindow", u"\u0417\u0430\u043a\u0430\u0437\u044b", None))
        self.StartButton_2.setText(QCoreApplication.translate("MainWindow", u"\u0417\u0430\u043f\u0443\u0441\u043a", None))
        self.PauseCheckBox_2.setText(QCoreApplication.translate("MainWindow", u"\u041f\u0430\u0443\u0437\u0430", None))
        self.ToReportDirButton_2.setText(QCoreApplication.translate("MainWindow", u"\u041f\u0435\u0440\u0435\u0439\u0442\u0438 \u0432 \u043f\u0430\u043f\u043a\u0443 \u0441\u043e \u0441\u043f\u0440\u0430\u0432\u043e\u0447\u043d\u0438\u043a\u0430\u043c\u0438 \u0438 \u043e\u0442\u0447\u0451\u0442\u0430\u043c\u0438", None))
        self.CatalogUpdateTimeLabel_2.setText(QCoreApplication.translate("MainWindow", u"\u041f\u043e\u0441\u043b\u0435\u0434\u043d\u0438\u0435 \u043e\u0431\u043d\u043e\u0432\u043b\u0435\u043d\u0438\u044f - \u0441\u043f\u0440\u0430\u0432\u043e\u0447\u043d\u0438\u043a\u0438:", None))
        self.CatalogUpdateTimeTableUpdateButton_2.setText("")
        self.CurrencyLabel_2.setText(QCoreApplication.translate("MainWindow", u"\u041a\u0443\u0440\u0441 \u0432\u0430\u043b\u044e\u0442:", None))
        self.CurrencyTableUpdateButton_2.setText("")
        self.CatalogUpdateTime_TimeLabel2.setText(QCoreApplication.translate("MainWindow", u"-", None))
        self.CurrencyTable_TimeLabel2.setText(QCoreApplication.translate("MainWindow", u"-", None))
        self.LogButton_2.setText("")
        self.groupBox.setTitle("")
        self.CreateBasePriceButton_2.setText(QCoreApplication.translate("MainWindow", u"\u0421\u0444\u043e\u0440\u043c\u0438\u0440\u043e\u0432\u0430\u0442\u044c", None))
        self.BasePriceLabel_2.setText(QCoreApplication.translate("MainWindow", u"\u0411\u0430\u0437\u043e\u0432\u0430\u044f \u0446\u0435\u043d\u0430", None))
        self.CreateMassOffersButton_2.setText(QCoreApplication.translate("MainWindow", u"\u0421\u0444\u043e\u0440\u043c\u0438\u0440\u043e\u0432\u0430\u0442\u044c", None))
        self.MassOffersLabel_2.setText(QCoreApplication.translate("MainWindow", u"\u041f\u0440\u0435\u0434\u043b\u043e\u0436\u0435\u043d\u0438\u0439 \u0432 \u043e\u043f\u0442\u0435", None))
        self.OpenBasePriceButton_2.setText(QCoreApplication.translate("MainWindow", u"\u041e\u0442\u043a\u0440\u044b\u0442\u044c", None))
        self.OpenMassOffersButton_2.setText(QCoreApplication.translate("MainWindow", u"\u041e\u0442\u043a\u0440\u044b\u0442\u044c", None))
        self.TimeSaveButton_2.setText(QCoreApplication.translate("MainWindow", u"\u0421\u043e\u0445\u0440\u0430\u043d\u0438\u0442\u044c \u0432\u0440\u0435\u043c\u044f", None))
        self.groupBox_3.setTitle("")
        self.Update3_0_ConditionSaveButton_2.setText(QCoreApplication.translate("MainWindow", u"\u0421\u043e\u0445\u0440\u0430\u043d\u0438\u0442\u044c", None))
        self.Update3_0_ConditionLabel_2.setText(QCoreApplication.translate("MainWindow", u"\u0412\u0440\u0435\u043c\u044f \u043f\u043e\u043b\u043d\u043e\u0433\u043e \u043e\u0431\u043d\u043e\u0432\u043b\u0435\u043d\u0438\u044f \u043f\u043e 4.0 \u0423\u0441\u043b\u043e\u0432\u0438\u044f\u043c", None))
        self.groupBox_2.setTitle("")
        self.ResetMailReporButton_2.setText(QCoreApplication.translate("MainWindow", u"\u041e\u0431\u043d\u0443\u043b\u0438\u0442\u044c \u043e\u0442\u0447\u0451\u0442", None))
        self.OpenPriceStatusButton_2.setText(QCoreApplication.translate("MainWindow", u"\u041e\u0442\u043a\u0440\u044b\u0442\u044c", None))
        self.CreatePriceStatusButton_2.setText(QCoreApplication.translate("MainWindow", u"\u0421\u043e\u0437\u0434\u0430\u0442\u044c \u043e\u0442\u0447\u0451\u0442", None))
        self.PriceStatusLabel_2.setText(QCoreApplication.translate("MainWindow", u"\u0421\u043e\u0441\u0442\u043e\u044f\u043d\u0438\u0435 \u043f\u0440\u0430\u0439\u0441\u043e\u0432", None))
        self.CreateMailReporButton_2.setText(QCoreApplication.translate("MainWindow", u"\u0421\u043e\u0437\u0434\u0430\u0442\u044c \u043e\u0442\u0447\u0451\u0442", None))
        self.OpenMailReporButton_2.setText(QCoreApplication.translate("MainWindow", u"\u041e\u0442\u043a\u0440\u044b\u0442\u044c", None))
        self.ResetPriceStatusButton_2.setText(QCoreApplication.translate("MainWindow", u"\u041e\u0431\u043d\u0443\u043b\u0438\u0442\u044c \u043e\u0442\u0447\u0451\u0442", None))
        self.MailReportLabel_2.setText(QCoreApplication.translate("MainWindow", u"\u041e\u0442\u0447\u0451\u0442 \u043f\u043e\u0447\u0442\u0430", None))
        self.CreateTotalCsv_2.setText(QCoreApplication.translate("MainWindow", u"\u0421\u043e\u0437\u0434\u0430\u0442\u044c \u0438\u0442\u043e\u0433\u043e\u0432\u044b\u0439 \u043f\u0440\u0430\u0439\u0441", None))
        self.TotalCountLabel_2.setText(QCoreApplication.translate("MainWindow", u"\u0412\u0441\u0435\u0433\u043e \u043f\u043e\u0437\u0438\u0446\u0438\u0439: -", None))
        self.ResetDBButton_2.setText(QCoreApplication.translate("MainWindow", u"\u041e\u0431\u043d\u0443\u043b\u0438\u0442\u044c \u0411\u0414", None))
        self.AddDBButton_2.setText(QCoreApplication.translate("MainWindow", u"\u0411\u0414+", None))
        self.tabWidget.setTabText(self.tabWidget.indexOf(self.tab_3), QCoreApplication.translate("MainWindow", u"\u0421\u043f\u0440\u0430\u0432\u043e\u0447\u043d\u0438\u043a\u0438", None))
    # retranslateUi

