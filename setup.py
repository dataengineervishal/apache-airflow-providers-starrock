from setuptools import setup, find_packages

setup(
    name='apache-airflow-providers-starrocks',
    version='0.0.1',
    description='Apache Airflow Provider for StarRocks (third-party, not officially affiliated with Apache)',
    long_description=open('README.md').read(),
    long_description_content_type='text/markdown',
    author='Vishal B',
    author_email='dataengineervishal@gmail.com',
    url='https://github.com/dataengineervishal/apache-airflow-providers-starrocks',
    packages=find_packages(),
    include_package_data=True,
    install_requires=[
        'apache-airflow>=2.5.0',
        'mysqlclient>=2.1.0', # pure c - recommended , faster
        # alternative (pure Python):
        # 'PyMySQL>=1.0.2',
    ],
    python_requires='>=3.7',
    license='Apache License 2.0',
    classifiers=[
        'Framework :: Apache Airflow',
        'License :: OSI Approved :: Apache Software License',
        'Programming Language :: Python :: 3',
        'Operating System :: OS Independent',
    ],
    # To include non pythong files in your installed package
    package_data={
        'starrocks': ['example_dags/*.py', 'provider.yaml'],
    },
    entry_points={
        'airflow.providers': [
            'starrocks=starrocks.__init__:get_provider_info',
        ],
    },
)